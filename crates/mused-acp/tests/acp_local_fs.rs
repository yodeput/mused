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
    FileEditToolCallContent, FsReadTextFileParams, FsWriteTextFileParams, RequestPermissionParams,
    RequestPermissionResult,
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
    assert_eq!(
        diff.old_text.as_deref().map(String::as_str),
        Some("hello world\n")
    );
    assert_eq!(diff.new_text.as_str(), "hello rust\n");
    assert!(diff.unified_diff().unwrap_or("").contains("-hello world"));
    assert!(diff.unified_diff().unwrap_or("").contains("+hello rust"));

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

#[test]
fn protocol_terminal_and_diff_content_blocks_round_trip_and_hide_top_level_unified_diff() {
    use mused_acp::protocol::{
        ContentToolCallContent, FileEditToolCallContent, TerminalToolCallContent, ToolCallContent,
    };

    // 1. TerminalToolCallContent serializes to {"type":"terminal","terminalId":"..."} and round-trips
    let term_block = ToolCallContent::Terminal(TerminalToolCallContent::new("term-42"));
    let term_json = serde_json::to_value(&term_block).unwrap();
    assert_eq!(
        term_json,
        json!({
            "type": "terminal",
            "terminalId": "term-42"
        })
    );
    let term_back: ToolCallContent = serde_json::from_value(term_json).unwrap();
    assert_eq!(term_back, term_block);

    // 2. FileEditToolCallContent has NO top-level unifiedDiff; places it in _meta.unifiedDiff
    let diff = FileEditToolCallContent::new(
        "/repo/src/lib.rs",
        Some("old\n".to_string()),
        "new\n",
        Some("--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1 @@\n-old\n+new\n".to_string()),
    );
    assert!(diff.unified_diff().unwrap().contains("-old"));
    let diff_block = ToolCallContent::Diff(diff.clone());
    let diff_json = serde_json::to_value(&diff_block).unwrap();
    assert_eq!(diff_json["type"], "diff");
    assert_eq!(diff_json["path"], "/repo/src/lib.rs");
    assert_eq!(diff_json["oldText"], "old\n");
    assert_eq!(diff_json["newText"], "new\n");
    assert!(
        diff_json.get("unifiedDiff").is_none() && diff_json.get("unified_diff").is_none(),
        "FileEditToolCallContent must not emit non-standard top-level unifiedDiff: {diff_json}"
    );
    assert!(
        diff_json["_meta"]["unifiedDiff"]
            .as_str()
            .unwrap()
            .contains("+new"),
        "unifiedDiff must live under _meta.unifiedDiff: {diff_json}"
    );
    let diff_back: ToolCallContent = serde_json::from_value(diff_json).unwrap();
    assert_eq!(diff_back, diff_block);

    // 3. ContentToolCallContent round-trips cleanly
    let text_block = ToolCallContent::Content(ContentToolCallContent::text("ok"));
    let text_json = serde_json::to_value(&text_block).unwrap();
    let text_back: ToolCallContent = serde_json::from_value(text_json).unwrap();
    assert_eq!(text_back, text_block);
}

#[tokio::test]
async fn run_command_emits_live_terminal_block_before_wait_and_preserves_wait_error_and_timeout_fidelity(
) {
    use mused_acp::local_fs::{ClientTerminalError, ClientTerminalRequester};
    use mused_acp::protocol::{
        SessionUpdate, TerminalCreateParams, TerminalCreateResult, TerminalExitStatus,
        TerminalIdParams, TerminalOutputResult, TerminalToolCallContent, TerminalWaitForExitResult,
        ToolCallContent,
    };
    use mused_acp::streaming::AcpClientSink;
    use tokio::sync::Notify;

    #[derive(Clone, Copy)]
    enum WaitMode {
        GatedOk,
        WaitError,
        HangForTimeout,
    }

    struct MockTerminal {
        id: String,
        mode: WaitMode,
        wait_entered: Arc<Notify>,
        wait_release: Arc<Notify>,
        killed: Mutex<bool>,
        released: Mutex<bool>,
    }

    #[async_trait]
    impl ClientTerminalRequester for MockTerminal {
        async fn create(
            &self,
            _params: TerminalCreateParams,
        ) -> Result<TerminalCreateResult, ClientTerminalError> {
            Ok(TerminalCreateResult {
                terminal_id: self.id.clone(),
            })
        }

        async fn output(
            &self,
            _params: TerminalIdParams,
        ) -> Result<TerminalOutputResult, ClientTerminalError> {
            Ok(TerminalOutputResult {
                output: "partial output\n".to_string(),
                truncated: false,
                exit_status: match self.mode {
                    WaitMode::GatedOk => Some(TerminalExitStatus {
                        exit_code: Some(0),
                        signal: None,
                    }),
                    _ => None,
                },
            })
        }

        async fn wait_for_exit(
            &self,
            _params: TerminalIdParams,
        ) -> Result<TerminalWaitForExitResult, ClientTerminalError> {
            self.wait_entered.notify_one();
            match self.mode {
                WaitMode::GatedOk => {
                    self.wait_release.notified().await;
                    Ok(TerminalWaitForExitResult {
                        exit_code: Some(0),
                        signal: None,
                    })
                }
                WaitMode::WaitError => Err(ClientTerminalError::Failed(
                    "terminal transport closed".to_string(),
                )),
                WaitMode::HangForTimeout => {
                    futures_util::future::pending::<()>().await;
                    unreachable!()
                }
            }
        }

        async fn kill(&self, _params: TerminalIdParams) -> Result<(), ClientTerminalError> {
            *self.killed.lock().await = true;
            Ok(())
        }

        async fn release(&self, _params: TerminalIdParams) -> Result<(), ClientTerminalError> {
            *self.released.lock().await = true;
            Ok(())
        }
    }

    struct RecordingSink {
        updates: Mutex<Vec<SessionUpdate>>,
    }

    #[async_trait]
    impl AcpClientSink for RecordingSink {
        async fn session_update(&self, _session_id: &str, update: SessionUpdate) {
            self.updates.lock().await.push(update);
        }

        fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
            None
        }

        fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
            None
        }
    }

    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));

    // 1. Live terminal content block is emitted BEFORE wait_for_exit returns
    let wait_entered = Arc::new(Notify::new());
    let wait_release = Arc::new(Notify::new());
    let term_ok = Arc::new(MockTerminal {
        id: "term-live-1".to_string(),
        mode: WaitMode::GatedOk,
        wait_entered: Arc::clone(&wait_entered),
        wait_release: Arc::clone(&wait_release),
        killed: Mutex::new(false),
        released: Mutex::new(false),
    });
    let sink = Arc::new(RecordingSink {
        updates: Mutex::new(Vec::new()),
    });
    let wfs = Arc::new(
        ConfinedWorkspaceFS::new(
            "s1",
            ws.clone(),
            Some(&env),
            ClientFsCaps::default(),
            None,
            None,
            Arc::clone(&gate),
            None,
        )
        .unwrap()
        .with_terminal(
            true,
            Some(Arc::clone(&term_ok) as Arc<dyn ClientTerminalRequester>),
        )
        .with_sink(Arc::clone(&sink) as Arc<dyn AcpClientSink>),
    );

    let wfs_task = Arc::clone(&wfs);
    let handle = tokio::spawn(async move {
        wfs_task
            .call_tool_rich(
                "workspace.run_command",
                &json!({ "command": "echo hi" }),
                Some("tc-term-1".to_string()),
                CancellationToken::new(),
            )
            .await
    });

    // Wait until wait_for_exit is actively blocked; live terminal block MUST already be emitted!
    wait_entered.notified().await;
    {
        let updates = sink.updates.lock().await;
        assert_eq!(
            updates.len(),
            1,
            "live terminal progress must emit before wait_for_exit completes"
        );
        match &updates[0] {
            SessionUpdate::ToolCallProgress {
                tool_call_id,
                name,
                status,
                content,
                locations,
                ..
            } => {
                assert_eq!(tool_call_id, "tc-term-1");
                assert_eq!(name.as_deref(), Some("workspace.run_command"));
                assert_eq!(status, "in_progress");
                assert_eq!(
                    content.as_ref(),
                    Some(&vec![ToolCallContent::Terminal(
                        TerminalToolCallContent::new("term-live-1")
                    )])
                );
                let locs = locations.as_ref().expect("locations must be present");
                assert_eq!(
                    locs[0].path,
                    fs::canonicalize(&ws).unwrap().display().to_string()
                );
            }
            other => panic!("expected ToolCallProgress, got {other:?}"),
        }
    }
    wait_release.notify_one();
    let ok_out = handle.await.unwrap().unwrap();
    assert!(!ok_out.is_error);
    assert_eq!(ok_out.terminal_id.as_deref(), Some("term-live-1"));
    assert!(*term_ok.released.lock().await);

    // 2. wait_for_exit error is NEVER swallowed — surfaces visibly with is_error: true
    let term_err = Arc::new(MockTerminal {
        id: "term-err-1".to_string(),
        mode: WaitMode::WaitError,
        wait_entered: Arc::new(Notify::new()),
        wait_release: Arc::new(Notify::new()),
        killed: Mutex::new(false),
        released: Mutex::new(false),
    });
    let wfs_err = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        Arc::clone(&gate),
        None,
    )
    .unwrap()
    .with_terminal(
        true,
        Some(Arc::clone(&term_err) as Arc<dyn ClientTerminalRequester>),
    );

    let err_out = wfs_err
        .call_tool_rich(
            "workspace.run_command",
            &json!({ "command": "echo fail" }),
            Some("tc-term-err".to_string()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(
        err_out.is_error,
        "terminal/wait_for_exit error must set is_error = true"
    );
    assert!(
        err_out
            .text
            .contains("[terminal/wait_for_exit error: terminal transport closed]"),
        "wait_for_exit error text must be surfaced visibly: {}",
        err_out.text
    );
    assert_eq!(err_out.terminal_id.as_deref(), Some("term-err-1"));
    assert!(*term_err.released.lock().await);

    // 3. ACP terminal timeout kills, releases, and marks is_error: true (never clean success)
    let term_timeout = Arc::new(MockTerminal {
        id: "term-to-1".to_string(),
        mode: WaitMode::HangForTimeout,
        wait_entered: Arc::new(Notify::new()),
        wait_release: Arc::new(Notify::new()),
        killed: Mutex::new(false),
        released: Mutex::new(false),
    });
    let wfs_to = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        Arc::clone(&gate),
        None,
    )
    .unwrap()
    .with_terminal(
        true,
        Some(Arc::clone(&term_timeout) as Arc<dyn ClientTerminalRequester>),
    );

    let to_out = wfs_to
        .call_tool_rich(
            "workspace.run_command",
            &json!({ "command": "sleep 30", "timeout_secs": 1 }),
            Some("tc-term-to".to_string()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(to_out.is_error, "terminal timeout must set is_error = true");
    assert!(*term_timeout.killed.lock().await);
    assert!(*term_timeout.released.lock().await);

    // 4. Local shell fallback timeout also marks is_error: true
    #[cfg(unix)]
    {
        let wfs_local = ConfinedWorkspaceFS::new(
            "s1",
            ws.clone(),
            Some(&env),
            ClientFsCaps::default(),
            None,
            None,
            Arc::clone(&gate),
            None,
        )
        .unwrap();
        let local_to = wfs_local
            .call_tool_rich(
                "workspace.run_command",
                &json!({ "command": "sleep 5", "timeout_secs": 1 }),
                None,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(
            local_to.is_error,
            "local shell fallback timeout must set is_error = true"
        );
    }
}

#[tokio::test]
async fn extract_tool_locations_and_permission_cards_populate_confined_absolute_paths() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(ws.join("src")).unwrap();
    fs::write(ws.join("src/lib.rs"), "pub fn a() {}\n").unwrap();
    let canon_ws = fs::canonicalize(&ws).unwrap();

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

    // read_file with line
    let read_locs = wfs.extract_tool_locations(
        "workspace.read_file",
        &json!({ "path": "src/lib.rs", "line": 12 }),
    );
    assert_eq!(read_locs.len(), 1);
    assert_eq!(
        read_locs[0].path,
        canon_ws.join("src/lib.rs").display().to_string()
    );
    assert_eq!(read_locs[0].line, Some(12));

    // move_file includes both source and destination
    let move_locs = wfs.extract_tool_locations(
        "workspace.move_file",
        &json!({ "from": "src/lib.rs", "to": "src/main.rs" }),
    );
    assert_eq!(move_locs.len(), 2);
    assert_eq!(
        move_locs[0].path,
        canon_ws.join("src/lib.rs").display().to_string()
    );
    assert_eq!(
        move_locs[1].path,
        canon_ws.join("src/main.rs").display().to_string()
    );

    // grep defaults to workspace root
    let grep_locs = wfs.extract_tool_locations("workspace.grep", &json!({ "pattern": "pub fn" }));
    assert_eq!(grep_locs.len(), 1);
    assert_eq!(grep_locs[0].path, canon_ws.display().to_string());

    // traversal outside cwd is NEVER exposed
    let esc_locs =
        wfs.extract_tool_locations("workspace.read_file", &json!({ "path": "../secret.txt" }));
    assert!(esc_locs.is_empty());

    // edit_file permission card carries tool_name + confined absolute location
    wfs.call_tool_rich(
        "workspace.edit_file",
        &json!({ "path": "src/lib.rs", "old_text": "pub fn a() {}", "new_text": "pub fn b() {}" }),
        Some("tc-edit-1".to_string()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let reqs = perm_req.requests.lock().await;
    assert_eq!(reqs.len(), 1);
    assert_eq!(
        reqs[0].tool_call.name.as_deref(),
        Some("workspace.edit_file")
    );
    let perm_locs = reqs[0]
        .tool_call
        .locations
        .as_ref()
        .expect("permission card must include locations");
    assert_eq!(
        perm_locs[0].path,
        canon_ws.join("src/lib.rs").display().to_string()
    );
}

#[tokio::test]
async fn workspace_read_skill_supports_monorepo_walkup_and_confined_subfiles() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("monorepo");
    let sub_pkg = repo.join("packages").join("web");
    let root_skill = repo.join(".agents").join("skills").join("repo-guide");
    let root_refs = root_skill.join("references");
    fs::create_dir_all(repo.join(".git")).unwrap();
    fs::create_dir_all(&sub_pkg).unwrap();
    fs::create_dir_all(&root_refs).unwrap();
    fs::write(
        root_skill.join("SKILL.md"),
        "---\ndescription: Shared monorepo engineering guide\n---\n# Repo Guide\nFollow root standards.\n",
    )
    .unwrap();
    fs::write(root_refs.join("api.md"), "API contract v2\n").unwrap();
    fs::write(repo.join("secret.txt"), "top-secret\n").unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        tmp.path().join("cfg").display().to_string(),
    );
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::Ask), Some(&env)));
    let wfs = ConfinedWorkspaceFS::new(
        "s-skill-walkup",
        sub_pkg.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap();

    // 1. Subdirectory inherits repo-root `.agents/skills/repo-guide` via walk-up
    let (main_doc, _) = wfs
        .call_tool(
            "workspace.read_skill",
            &json!({ "name": "repo-guide" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(main_doc.contains("[Skill: repo-guide (workspace)]"));
    assert!(main_doc.contains("Follow root standards."));

    // 2. Reading a relative sub-file inside the skill directory succeeds
    let (sub_doc, _) = wfs
        .call_tool(
            "workspace.read_skill",
            &json!({ "name": "repo-guide", "sub_path": "references/api.md" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(sub_doc.contains("references/api.md"));
    assert!(sub_doc.contains("API contract v2"));

    // 3. Traversal escaping the skill directory is rejected
    let err = wfs
        .call_tool(
            "workspace.read_skill",
            &json!({ "name": "repo-guide", "sub_path": "../../../secret.txt" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("path traversal"));
}

#[tokio::test]
async fn exact_edit_ambiguous_error_unique_and_replace_all_unchanged() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    fs::write(ws.join("dup.txt"), "repeat\nunique\nrepeat\nrepeat").unwrap();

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

    // Ambiguous exact match: full error string is byte-identical to the
    // pre-fix format, every match line listed (including the final line
    // with no trailing newline), and the file is untouched.
    let err = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({ "path": "dup.txt", "old_text": "repeat", "new_text": "changed" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "old_text matched 3 times in dup.txt at lines 1, 3, 4; \
         set replace_all=true or provide more surrounding context"
    );
    assert_eq!(
        fs::read_to_string(ws.join("dup.txt")).unwrap(),
        "repeat\nunique\nrepeat\nrepeat"
    );

    // Unique exact match still edits only that occurrence.
    let (msg, diff) = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({ "path": "dup.txt", "old_text": "unique", "new_text": "single" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(msg.contains("Edited dup.txt"), "unexpected message: {msg}");
    assert!(diff.is_some());
    assert_eq!(
        fs::read_to_string(ws.join("dup.txt")).unwrap(),
        "repeat\nsingle\nrepeat\nrepeat"
    );

    // replace_all still replaces every occurrence.
    let (msg, diff) = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({
                "path": "dup.txt",
                "old_text": "repeat",
                "new_text": "changed",
                "replace_all": true
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(msg.contains("Edited dup.txt"), "unexpected message: {msg}");
    assert!(diff.is_some());
    assert_eq!(
        fs::read_to_string(ws.join("dup.txt")).unwrap(),
        "changed\nsingle\nchanged\nchanged"
    );
}

fn grep_list_wfs(tmp: &TempDir, ws: &std::path::Path) -> ConfinedWorkspaceFS {
    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    ConfinedWorkspaceFS::new(
        "s1",
        ws.to_path_buf(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap()
}

#[tokio::test]
async fn grep_list_sorted_order_cap_truncated_context_binary_and_large_file() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(ws.join("a")).unwrap();
    fs::create_dir_all(ws.join("src/deep")).unwrap();
    fs::create_dir_all(ws.join("node_modules/pkg")).unwrap();
    // Component order (grep) visits a/b.txt before a-b.txt; string order
    // (list) shows a-b.txt first. Both must be preserved.
    fs::write(ws.join("a/b.txt"), "needle in a/b\n").unwrap();
    fs::write(ws.join("a-b.txt"), "needle in a-b\n").unwrap();
    fs::write(ws.join(".env"), "needle in env\n").unwrap();
    fs::write(ws.join("src/main.rs"), "needle main\n").unwrap();
    fs::write(ws.join("src/deep/lib.rs"), "needle lib\n").unwrap();
    fs::write(ws.join("node_modules/pkg/index.js"), "needle excluded\n").unwrap();
    fs::write(ws.join("binary.bin"), b"needle\x00binary\n").unwrap();
    let mut big = vec![b'x'; 4 * 1024 * 1024 + 1];
    big[..6].copy_from_slice(b"needle");
    fs::write(ws.join("big.txt"), &big).unwrap();
    fs::write(
        ws.join("ctx.txt"),
        "one\nneedle two\nthree\nneedle four\nfive\n",
    )
    .unwrap();
    let wfs = grep_list_wfs(&tmp, &ws);

    let listed = wfs.list_files(".", None, true, 3).await.unwrap();
    assert_eq!(listed, ".env\na-b.txt\na/b.txt\n... (+5 more entries)");
    let listed_rs = wfs.list_files(".", Some("**/*.rs"), true, 1).await.unwrap();
    assert_eq!(listed_rs, "src/deep/lib.rs\n... (+1 more entries)");
    // Name-only glob matches nested files, as before.
    let listed_name = wfs.list_files(".", Some("*.rs"), true, 200).await.unwrap();
    assert_eq!(listed_name, "src/deep/lib.rs\nsrc/main.rs");
    // Brackets are literal, not a character class.
    let listed_brackets = wfs
        .list_files(".", Some("[abc].rs"), true, 200)
        .await
        .unwrap();
    assert_eq!(listed_brackets, "(empty)");
    // Non-recursive: dirs carry a trailing slash, excluded dirs included.
    let listed_flat = wfs.list_files(".", None, false, 200).await.unwrap();
    assert_eq!(
        listed_flat,
        ".env\na-b.txt\na/\nbig.txt\nbinary.bin\nctx.txt\nnode_modules/\nsrc/"
    );

    let found = wfs
        .grep("needle", ".", None, true, true, 0, 100)
        .await
        .unwrap();
    assert_eq!(
        found,
        ".env:1: needle in env\n\
         a/b.txt:1: needle in a/b\n\
         a-b.txt:1: needle in a-b\n\
         ctx.txt:2: needle two\n\
         ctx.txt:4: needle four\n\
         src/deep/lib.rs:1: needle lib\n\
         src/main.rs:1: needle main"
    );
    // Exactly cap matches: no truncation note. One more: truncated.
    let capped_exact = wfs
        .grep("needle", ".", Some("*.rs"), true, true, 0, 2)
        .await
        .unwrap();
    assert_eq!(
        capped_exact,
        "src/deep/lib.rs:1: needle lib\nsrc/main.rs:1: needle main"
    );
    let capped = wfs
        .grep("needle", ".", None, true, true, 0, 2)
        .await
        .unwrap();
    assert_eq!(
        capped,
        ".env:1: needle in env\na/b.txt:1: needle in a/b\n... [truncated at 2 matches]"
    );
    // Overlapping context ranges are printed once, match lines keep ':'
    // only when first shown as a match.
    let with_ctx = wfs
        .grep("needle", "ctx.txt", None, true, true, 1, 100)
        .await
        .unwrap();
    assert_eq!(
        with_ctx,
        "ctx.txt:1- one\nctx.txt:2: needle two\nctx.txt:3- three\nctx.txt:4: needle four\nctx.txt:5- five"
    );
    let adjacent = wfs
        .grep("needle|three", "ctx.txt", None, true, true, 1, 100)
        .await
        .unwrap();
    assert_eq!(
        adjacent,
        "ctx.txt:1- one\nctx.txt:2: needle two\nctx.txt:3- three\nctx.txt:4- needle four\nctx.txt:5- five"
    );
    // Case-insensitive literal prefilter path and regex path agree.
    let folded = wfs
        .grep("NEEDLE", "ctx.txt", None, true, false, 0, 100)
        .await
        .unwrap();
    assert_eq!(folded, "ctx.txt:2: needle two\nctx.txt:4: needle four");
    let none = wfs
        .grep("absent", ".", None, true, true, 0, 100)
        .await
        .unwrap();
    assert_eq!(none, "(no matches)");
}

#[cfg(unix)]
#[tokio::test]
async fn grep_list_symlink_escape_cycle_alias_and_hardlink() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(ws.join("real")).unwrap();
    fs::create_dir_all(&outside).unwrap();
    fs::write(ws.join("real/file.txt"), "needle real\n").unwrap();
    fs::write(outside.join("secret.txt"), "needle secret\n").unwrap();
    fs::hard_link(ws.join("real/file.txt"), ws.join("hard.txt")).unwrap();
    std::os::unix::fs::symlink(&outside, ws.join("escape_dir")).unwrap();
    std::os::unix::fs::symlink(outside.join("secret.txt"), ws.join("escape_file.txt")).unwrap();
    std::os::unix::fs::symlink(ws.join("real"), ws.join("alias_dir")).unwrap();
    std::os::unix::fs::symlink(&ws, ws.join("loop_root")).unwrap();
    std::os::unix::fs::symlink(ws.join("real"), ws.join("real/self_loop")).unwrap();
    std::os::unix::fs::symlink(ws.join("missing.txt"), ws.join("dangling_in.txt")).unwrap();
    std::os::unix::fs::symlink(outside.join("missing.txt"), ws.join("dangling_out.txt")).unwrap();
    let wfs = grep_list_wfs(&tmp, &ws);

    // Escapes are invisible; aliases are walked under each logical
    // prefix, and ancestor cycles are re-enumerated until the 40-hop
    // symlink cap rejects them, as the pre-streaming walk did (exact
    // old-walk equality is pinned by the differential unit test in
    // local_fs.rs; counts here stay OS-traversal-limit independent).
    let listed = wfs.list_files(".", None, true, 10_000).await.unwrap();
    let listed_lines: Vec<&str> = listed.lines().collect();
    assert!(
        listed_lines.len() > 100,
        "cycle aliases enumerated: {}",
        listed_lines.len()
    );
    assert_eq!(listed_lines.first(), Some(&"alias_dir/file.txt"));
    assert!(listed_lines.contains(&"loop_root/loop_root/hard.txt"));
    assert!(listed_lines.contains(&"alias_dir/self_loop/self_loop/file.txt"));
    assert!(!listed.contains("secret"));
    let found = wfs
        .grep("needle", ".", None, true, true, 0, 100)
        .await
        .unwrap();
    let found_lines: Vec<&str> = found.lines().collect();
    assert_eq!(found_lines.len(), 101, "100 matches plus truncation note");
    assert_eq!(found_lines[0], "alias_dir/file.txt:1: needle real");
    assert_eq!(found_lines.last(), Some(&"... [truncated at 100 matches]"));
    assert!(!found.contains("secret"));
    // Non-recursive: dangling-inside is listed, escapes are not, the alias
    // dir carries a slash.
    let flat = wfs.list_files(".", None, false, 200).await.unwrap();
    assert_eq!(
        flat,
        "alias_dir/\ndangling_in.txt\nhard.txt\nloop_root/\nreal/"
    );
}

#[tokio::test]
async fn list_adversarial_glob_terminates() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    fs::write(ws.join(format!("{}.rs", "a".repeat(190))), "x\n").unwrap();
    let wfs = grep_list_wfs(&tmp, &ws);
    let listed = wfs
        .list_files(".", Some("**a**a**a**b"), true, 200)
        .await
        .unwrap();
    assert_eq!(listed, "(empty)");
}

/// Large tree (past the grep serial prefix and the list frontier) so
/// the bounded-parallel paths run: order, exact cap, truncation,
/// totals, and a symlink alias must match the serial walk exactly.
#[cfg(unix)]
#[tokio::test]
async fn grep_list_parallel_large_tree_order_cap_and_alias() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    for d in 0..40 {
        let dir = ws.join(format!("d{d:02}"));
        fs::create_dir_all(&dir).unwrap();
        for f in 0..40 {
            fs::write(
                dir.join(format!("f{f:02}.txt")),
                format!("before\nneedle d{d:02} f{f:02}\nafter\n"),
            )
            .unwrap();
        }
    }
    std::os::unix::fs::symlink(ws.join("d00"), ws.join("alias_dir")).unwrap();
    let wfs = grep_list_wfs(&tmp, &ws);
    // 1600 real files + 40 through the alias.

    let listed = wfs.list_files(".", None, true, 10).await.unwrap();
    assert_eq!(
        listed,
        "alias_dir/f00.txt\nalias_dir/f01.txt\nalias_dir/f02.txt\nalias_dir/f03.txt\n\
         alias_dir/f04.txt\nalias_dir/f05.txt\nalias_dir/f06.txt\nalias_dir/f07.txt\n\
         alias_dir/f08.txt\nalias_dir/f09.txt\n... (+1630 more entries)"
    );
    let listed_all = wfs
        .list_files(".", Some("*.txt"), true, 2000)
        .await
        .unwrap();
    let listed_lines: Vec<&str> = listed_all.lines().collect();
    assert_eq!(listed_lines.len(), 1640);
    assert_eq!(listed_lines.first(), Some(&"alias_dir/f00.txt"));
    assert_eq!(listed_lines.last(), Some(&"d39/f39.txt"));

    // Cap proof lands in the parallel phase (past the 256-file serial
    // prefix): alias 40 + d00..d10 440 = 480, so match 500 is d11/f19.
    let capped = wfs
        .grep("needle", ".", None, true, true, 0, 500)
        .await
        .unwrap();
    let capped_lines: Vec<&str> = capped.lines().collect();
    assert_eq!(capped_lines.len(), 501);
    assert_eq!(capped_lines[0], "alias_dir/f00.txt:2: needle d00 f00");
    assert_eq!(capped_lines[499], "d11/f19.txt:2: needle d11 f19");
    assert_eq!(capped_lines.last(), Some(&"... [truncated at 500 matches]"));

    // Context blocks merge partially across segments exactly.
    let with_ctx = wfs
        .grep("needle", ".", None, true, true, 1, 500)
        .await
        .unwrap();
    let ctx_lines: Vec<&str> = with_ctx.lines().collect();
    assert_eq!(ctx_lines.len(), 1501);
    assert_eq!(ctx_lines[1497], "d11/f19.txt:1- before");
    assert_eq!(ctx_lines[1498], "d11/f19.txt:2: needle d11 f19");
    assert_eq!(ctx_lines[1499], "d11/f19.txt:3- after");
    assert_eq!(ctx_lines.last(), Some(&"... [truncated at 500 matches]"));

    // Cap exactly at the total: no truncation note.
    let exact = wfs
        .grep("needle", ".", None, true, true, 0, 1640)
        .await
        .unwrap();
    let exact_lines: Vec<&str> = exact.lines().collect();
    assert_eq!(exact_lines.len(), 1640);
    assert_eq!(exact_lines.last(), Some(&"d39/f39.txt:2: needle d39 f39"));

    // Case-insensitive fold prefilter across the parallel phase.
    let folded = wfs
        .grep("NEEDLE", ".", None, true, false, 0, 300)
        .await
        .unwrap();
    assert_eq!(folded.lines().count(), 301);

    let none = wfs
        .grep("absent", ".", None, true, true, 0, 100)
        .await
        .unwrap();
    assert_eq!(none, "(no matches)");
}

/// Local fallback streams output through the cap: huge output is
/// drain-discarded with exact truncation, exact-cap is not truncated,
/// stderr separator/exit code/lossy decoding are preserved, and a
/// timeout returns the partial output captured so far.
#[cfg(unix)]
#[tokio::test]
async fn run_command_local_streaming_cap_exit_lossy_and_timeout_partial() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let wfs = grep_list_wfs(&tmp, &ws);

    let huge = wfs
        .run_command_rich(
            "yes x | head -c 5242880",
            None,
            60,
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(huge.exit_code, Some(0));
    assert!(!huge.timed_out);
    assert!(huge.text.starts_with("[exit_code: 0]\nx\nx\n"));
    assert!(huge.text.ends_with("\n... [output truncated]"));
    // header + 64KiB combined + truncation note
    assert_eq!(huge.text.len(), 15 + 65536 + 23);

    let exact = wfs
        .run_command_rich(
            "yes x | head -c 65536",
            None,
            60,
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(exact.exit_code, Some(0));
    assert!(!exact.text.contains("[output truncated]"));
    assert_eq!(exact.text.len(), 15 + 65536);

    let mixed = wfs
        .run_command_rich(
            "printf 'out'; printf 'err\\n' >&2; exit 3",
            None,
            60,
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(mixed.exit_code, Some(3));
    assert_eq!(mixed.text, "[exit_code: 3]\nout\nerr\n");

    let lossy = wfs
        .run_command_rich(
            "printf '\\303\\251\\377y\\n'",
            None,
            60,
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(lossy.text, "[exit_code: 0]\n\u{e9}\u{fffd}y\n");

    let timed = wfs
        .run_command_rich(
            "printf 'partial\\n'; sleep 5",
            None,
            1,
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(timed.timed_out);
    assert_eq!(timed.signal.as_deref(), Some("TIMEOUT"));
    assert_eq!(timed.exit_code, None);
    assert_eq!(timed.text, "[timed out after 1s]\npartial\n");
}

/// R7 differential corpus: resolve-once dispatch + suffix-only lstat must
/// keep confinement Ok values and error strings byte-identical.
#[tokio::test]
async fn resolve_once_differential_corpus_and_dispatch_locations() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(ws.join("a/b")).unwrap();
    fs::create_dir_all(&outside).unwrap();
    fs::write(ws.join("a/b/file.txt"), "hello\n").unwrap();
    fs::write(outside.join("secret.txt"), "nope").unwrap();
    let canon_ws = fs::canonicalize(&ws).unwrap();
    let canon_outside = fs::canonicalize(&outside).unwrap();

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

    let escape = |raw: &str| format!("Path escapes session workspace root: {raw:?}");
    let err = |raw: &str| wfs.resolve_confined_path(raw).unwrap_err().to_string();

    // `..` escape and `..` staying inside.
    assert_eq!(
        err("../outside/secret.txt"),
        escape("../outside/secret.txt")
    );
    assert_eq!(err("a/../../outside"), escape("a/../../outside"));
    assert_eq!(
        wfs.resolve_confined_path("a/b/../b/file.txt").unwrap(),
        canon_ws.join("a/b/file.txt")
    );
    // Absolute inside / outside.
    assert_eq!(
        wfs.resolve_confined_path(&canon_ws.join("a/b/file.txt").display().to_string())
            .unwrap(),
        canon_ws.join("a/b/file.txt")
    );
    let abs_out = canon_outside.join("secret.txt").display().to_string();
    assert_eq!(err(&abs_out), escape(&abs_out));
    // Nonexistent deep path inside stays lexical.
    assert_eq!(
        wfs.resolve_confined_path("x/y/z/new.txt").unwrap(),
        canon_ws.join("x/y/z/new.txt")
    );
    // `~` expands to the real home, outside this temp workspace.
    if let Ok(home) = std::env::var("HOME") {
        if !canon_ws.starts_with(&home) {
            assert_eq!(err("~"), escape("~"));
            assert_eq!(err("~/secret.txt"), escape("~/secret.txt"));
        }
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        symlink(outside.join("secret.txt"), ws.join("escape_file")).unwrap();
        assert_eq!(err("escape_file"), escape("escape_file"));
        symlink(&outside, ws.join("escape_dir")).unwrap();
        assert_eq!(
            err("escape_dir/secret.txt"),
            escape("escape_dir/secret.txt")
        );
        // Dangling symlink escaping cwd is still an escape.
        symlink(outside.join("missing.txt"), ws.join("dangling_out")).unwrap();
        assert_eq!(err("dangling_out"), escape("dangling_out"));
        // Dangling symlink staying inside resolves to its inside target.
        symlink("a/b/missing.txt", ws.join("dangling_in")).unwrap();
        assert_eq!(
            wfs.resolve_confined_path("dangling_in").unwrap(),
            canon_ws.join("a/b/missing.txt")
        );
        // Relative symlink escaping via `..`.
        symlink("../outside/secret.txt", ws.join("rel_escape")).unwrap();
        assert_eq!(err("rel_escape"), escape("rel_escape"));
        // Symlink inside -> inside.
        symlink("a/b/file.txt", ws.join("alias_file")).unwrap();
        assert_eq!(
            wfs.resolve_confined_path("alias_file").unwrap(),
            canon_ws.join("a/b/file.txt")
        );
        // Cyclic symlinks: exact loop error naming the candidate.
        symlink("loop_b", ws.join("loop_a")).unwrap();
        symlink("loop_a", ws.join("loop_b")).unwrap();
        assert_eq!(
            err("loop_a"),
            format!(
                "symlink loop detected while resolving {}",
                canon_ws.join("loop_a").display()
            )
        );
        symlink("self_loop", ws.join("self_loop")).unwrap();
        assert_eq!(
            err("self_loop"),
            format!(
                "symlink loop detected while resolving {}",
                canon_ws.join("self_loop").display()
            )
        );
    }

    // Dispatch locations come from the single resolution.
    let out = wfs
        .call_tool_rich(
            "workspace.read_file",
            &json!({ "path": "a/b/file.txt", "line": 1 }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(out.locations.len(), 1);
    assert_eq!(
        out.locations[0].path,
        canon_ws.join("a/b/file.txt").display().to_string()
    );
    assert_eq!(out.locations[0].line, Some(1));

    let out = wfs
        .call_tool_rich(
            "workspace.list_files",
            &json!({}),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(out.locations[0].path, canon_ws.display().to_string());

    let out = wfs
        .call_tool_rich(
            "workspace.move_file",
            &json!({ "from": "a/b/file.txt", "to": "a/b/moved.txt" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(out.locations.len(), 2);
    assert_eq!(
        out.locations[0].path,
        canon_ws.join("a/b/file.txt").display().to_string()
    );
    assert_eq!(
        out.locations[1].path,
        canon_ws.join("a/b/moved.txt").display().to_string()
    );

    // Arc-shared diff fields serialize to identical bytes.
    let diff = FileEditToolCallContent::new(
        "/ws/a.txt",
        Some("old\n".to_string()),
        "new\n",
        Some("@@ -1 +1 @@".to_string()),
    );
    assert_eq!(
        serde_json::to_string(&diff).unwrap(),
        r#"{"type":"diff","path":"/ws/a.txt","oldText":"old\n","newText":"new\n","_meta":{"unifiedDiff":"@@ -1 +1 @@"}}"#
    );
    let diff = FileEditToolCallContent::new("/ws/a.txt", None, "new\n", None);
    assert_eq!(
        serde_json::to_string(&diff).unwrap(),
        r#"{"type":"diff","path":"/ws/a.txt","newText":"new\n"}"#
    );
}
