use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use mused_acp::local_fs::{ClientFsCaps, ClientFsError, ClientFsRequester, ConfinedWorkspaceFS};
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
    assert_eq!(content, "API_KEY=local_dev\n");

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
    assert_eq!(read_out, "from client\n");
    assert_eq!(client_fs.reads.lock().await.len(), 1);

    let (_wmsg, _diff) = wfs
        .write_file(
            "notes.md",
            "updated via client\n",
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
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
    assert_eq!(chunk, "line2\nline3\nline4\n");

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
    assert!(
        out.contains(&sub.canonicalize().unwrap().display().to_string()),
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
