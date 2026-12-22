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
