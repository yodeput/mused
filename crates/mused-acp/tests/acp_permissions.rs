use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Map};
use tempfile::TempDir;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use mused_acp::permissions::{
    mcp_scope, touches_git_dir, PermissionAction, PermissionGate, PermissionRequest,
    PermissionRequestError, PermissionRequester, RememberState,
};
use mused_acp::protocol::{RequestPermissionParams, RequestPermissionResult};
use mused_acp::sessions::{AcpMode, SessionStore};

struct MockRequester {
    response: RequestPermissionResult,
    calls: AtomicUsize,
}

impl MockRequester {
    fn new(response: RequestPermissionResult) -> Self {
        Self {
            response,
            calls: AtomicUsize::new(0),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl PermissionRequester for MockRequester {
    async fn request_permission(
        &self,
        _params: RequestPermissionParams,
    ) -> Result<RequestPermissionResult, PermissionRequestError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.response.clone())
    }
}

struct BlockingRequester {
    entered: Arc<Notify>,
}

#[async_trait]
impl PermissionRequester for BlockingRequester {
    async fn request_permission(
        &self,
        _params: RequestPermissionParams,
    ) -> Result<RequestPermissionResult, PermissionRequestError> {
        self.entered.notify_one();
        futures_util::future::pending::<()>().await;
        unreachable!()
    }
}

#[test]
fn session_store_persists_mappings_atomically_at_0600() {
    let tmp = TempDir::new().unwrap();
    let sessions_path = tmp
        .path()
        .join("accounts")
        .join("default")
        .join("sessions.json");
    let store = SessionStore::new(sessions_path.clone());

    let mut fields = Map::new();
    fields.insert("muse_session_id".into(), json!("muse-thread-42"));
    fields.insert("cwd".into(), json!("/tmp/project-a"));
    fields.insert("mode".into(), json!("auto_edits"));
    fields.insert("title".into(), json!("Refactor ACP"));

    let saved = store.upsert("acp-1", fields).unwrap();
    assert_eq!(saved.session_id, "acp-1");
    assert_eq!(saved.muse_session_id.as_deref(), Some("muse-thread-42"));
    assert_eq!(saved.mode.as_deref(), Some("auto_edits"));

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&sessions_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "sessions.json must be persisted at 0600");
    }

    let fetched = store.get("acp-1").unwrap().expect("record must exist");
    assert_eq!(fetched.title.as_deref(), Some("Refactor ACP"));

    let by_muse = store
        .find_by_muse_session("muse-thread-42")
        .unwrap()
        .expect("find_by_muse_session must locate mapping");
    assert_eq!(by_muse.session_id, "acp-1");

    assert!(store.remove("acp-1").unwrap());
    assert!(store.get("acp-1").unwrap().is_none());
}

#[test]
fn session_store_skips_redundant_writes_when_fields_are_unchanged() {
    let tmp = TempDir::new().unwrap();
    let sessions_path = tmp
        .path()
        .join("accounts")
        .join("default")
        .join("sessions.json");
    let store = SessionStore::new(sessions_path.clone());

    let mut fields = Map::new();
    fields.insert("muse_session_id".into(), json!("muse-1"));
    fields.insert("title".into(), json!("Stable Title"));

    let first = store.upsert("acp-noop", fields.clone()).unwrap();
    let mtime_before = std::fs::metadata(&sessions_path)
        .unwrap()
        .modified()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));

    let second = store.upsert("acp-noop", fields).unwrap();
    let mtime_after = std::fs::metadata(&sessions_path)
        .unwrap()
        .modified()
        .unwrap();
    assert!(
        (first.updated_at - second.updated_at).abs() < 1e-3,
        "updated_at drifted beyond JSON f64 round-trip tolerance: {} vs {}",
        first.updated_at,
        second.updated_at
    );
    assert_eq!(
        mtime_before, mtime_after,
        "unchanged upsert must not rewrite disk"
    );
}

#[tokio::test]
async fn mode_policies_apply_correctly_across_ask_auto_edits_and_full_auto() {
    let gate = PermissionGate::new(Some(AcpMode::Ask), None);

    // ask: nothing auto-approved
    assert!(!gate.is_auto_approved("s1", PermissionAction::WorkspaceSync));
    assert!(!gate.is_auto_approved("s1", PermissionAction::LocalEdit));
    assert!(!gate.is_auto_approved("s1", PermissionAction::PatchApply));
    assert!(!gate.is_auto_approved("s1", PermissionAction::McpTool));
    assert!(!gate.is_auto_approved("s1", PermissionAction::MuseEgress));

    // auto_edits: workspace_sync, local_edit, patch_apply auto-approved; mcp_tool & muse_egress prompt
    gate.set_mode("s1", "auto_edits").unwrap();
    assert!(gate.is_auto_approved("s1", PermissionAction::WorkspaceSync));
    assert!(gate.is_auto_approved("s1", PermissionAction::LocalEdit));
    assert!(gate.is_auto_approved("s1", PermissionAction::PatchApply));
    assert!(!gate.is_auto_approved("s1", PermissionAction::McpTool));
    assert!(!gate.is_auto_approved("s1", PermissionAction::MuseEgress));

    // full_auto: mcp_tool also auto-approved; muse_egress still prompts
    gate.set_mode("s1", "full_auto").unwrap();
    assert!(gate.is_auto_approved("s1", PermissionAction::McpTool));
    assert!(!gate.is_auto_approved("s1", PermissionAction::MuseEgress));

    // Invalid mode rejected
    assert!(gate.set_mode("s1", "yolo").is_err());
}

#[tokio::test]
async fn git_dir_writes_always_force_prompt_even_in_full_auto_and_are_never_cached() {
    let gate = PermissionGate::new(Some(AcpMode::FullAuto), None);
    let requester = MockRequester::new(RequestPermissionResult::selected("allow_once"));

    assert!(touches_git_dir(std::path::Path::new(".git/config"), None));
    assert!(touches_git_dir(
        std::path::Path::new(".GIT/hooks/pre-commit"),
        None
    ));
    assert!(touches_git_dir(
        std::path::Path::new("sub/GIT~1/HEAD"),
        None
    ));
    assert!(!touches_git_dir(std::path::Path::new("src/main.rs"), None));

    // First forced prompt in full_auto must still call requester
    let mut req1 = PermissionRequest::new("s1", PermissionAction::LocalEdit, "Edit .git/config");
    req1.force_prompt = true;
    let d1 = gate
        .check(req1, CancellationToken::new(), Some(&requester))
        .await
        .unwrap();
    assert!(d1.allowed);
    assert!(!d1.auto_approved);
    assert!(!d1.from_cache);
    assert_eq!(requester.call_count(), 1);

    // Second forced prompt must NOT be cached even if someone tried to remember local_edit
    gate.remember("s1", "local_edit", RememberState::Allow);
    let mut req2 = PermissionRequest::new("s1", PermissionAction::LocalEdit, "Edit .git/config");
    req2.force_prompt = true;
    let d2 = gate
        .check(req2, CancellationToken::new(), Some(&requester))
        .await
        .unwrap();
    assert!(d2.allowed);
    assert!(!d2.from_cache);
    assert_eq!(requester.call_count(), 2);
}

#[tokio::test]
async fn unknown_permission_option_id_fails_closed_and_dotted_mcp_server_scope_uses_last_dot() {
    let gate = PermissionGate::new(Some(AcpMode::Ask), None);

    // Unknown option_id must fail closed (denied)
    let bad_req = MockRequester::new(RequestPermissionResult::selected("allow_magic_override"));
    let req = PermissionRequest::new("s1", PermissionAction::McpTool, "Run tool");
    let dec = gate
        .check(req, CancellationToken::new(), Some(&bad_req))
        .await
        .unwrap();
    assert!(!dec.allowed, "unknown option_id must fail closed");

    // Dotted server name scope fallback uses LAST dot (`rsplit_once('.')`)
    let server_scope = mcp_scope("com.example.docs", None);
    let tool_scope = mcp_scope("com.example.docs", Some("search"));
    assert_eq!(server_scope, "mcp:com.example.docs");
    assert_eq!(tool_scope, "mcp:com.example.docs.search");

    gate.remember("s1", &server_scope, RememberState::Allow);
    assert_eq!(
        gate.get_remembered("s1", &tool_scope),
        Some(RememberState::Allow)
    );
    // Unrelated prefix must NOT match
    assert_eq!(gate.get_remembered("s1", "mcp:com.example.other"), None);
}

#[tokio::test]
async fn muse_egress_is_never_auto_approved_or_locally_cached() {
    let gate = PermissionGate::new(Some(AcpMode::FullAuto), None);
    let requester = MockRequester::new(RequestPermissionResult::selected("allow_always"));

    let mut req1 = PermissionRequest::new("s1", PermissionAction::MuseEgress, "Approve egress");
    req1.scope = Some("egress:example.com".to_string());
    let d1 = gate
        .check(req1, CancellationToken::new(), Some(&requester))
        .await
        .unwrap();
    assert!(d1.allowed);
    assert!(!d1.auto_approved);
    assert!(!d1.from_cache);
    assert_eq!(requester.call_count(), 1);

    // Second check with same scope MUST prompt again (never locally cached)
    let mut req2 = PermissionRequest::new("s1", PermissionAction::MuseEgress, "Approve egress");
    req2.scope = Some("egress:example.com".to_string());
    let d2 = gate
        .check(req2, CancellationToken::new(), Some(&requester))
        .await
        .unwrap();
    assert!(d2.allowed);
    assert!(!d2.from_cache);
    assert_eq!(requester.call_count(), 2);
}

#[tokio::test]
async fn cancellation_races_cleanly_against_pending_permission_request() {
    let gate = PermissionGate::new(Some(AcpMode::Ask), None);
    let entered = Arc::new(Notify::new());
    let requester = BlockingRequester {
        entered: Arc::clone(&entered),
    };
    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();
    let entered_wait = Arc::clone(&entered);

    tokio::spawn(async move {
        entered_wait.notified().await;
        cancel_trigger.cancel();
    });

    let req = PermissionRequest::new("s1", PermissionAction::LocalEdit, "Edit file");
    let dec = tokio::time::timeout(
        Duration::from_secs(2),
        gate.check(req, cancel, Some(&requester)),
    )
    .await
    .expect("cancellation must unblock check promptly")
    .unwrap();

    assert!(!dec.allowed);
    assert!(dec.cancelled);
    assert_eq!(dec.option_id, "cancelled");
}

#[tokio::test]
async fn permission_gate_forwards_tool_name_and_locations_to_tool_call_update() {
    use mused_acp::protocol::ToolCallLocation;
    use tokio::sync::Mutex;

    struct CaptureRequester {
        captured: Mutex<Vec<RequestPermissionParams>>,
    }

    #[async_trait]
    impl PermissionRequester for CaptureRequester {
        async fn request_permission(
            &self,
            params: RequestPermissionParams,
        ) -> Result<RequestPermissionResult, PermissionRequestError> {
            self.captured.lock().await.push(params);
            Ok(RequestPermissionResult::selected("allow_once"))
        }
    }

    let tmp = TempDir::new().unwrap();
    let mut env = std::collections::BTreeMap::new();
    env.insert("HOME".into(), tmp.path().display().to_string());
    let gate = PermissionGate::new(Some(AcpMode::Ask), Some(&env));
    let requester = CaptureRequester {
        captured: Mutex::new(Vec::new()),
    };

    let mut req = PermissionRequest::new("s1", PermissionAction::LocalEdit, "Edit src/lib.rs");
    req.tool_name = Some("workspace.edit_file".to_string());
    req.kind = Some("edit".to_string());
    req.locations = vec![ToolCallLocation {
        path: "/repo/src/lib.rs".to_string(),
        line: Some(10),
    }];

    let dec = gate
        .check(req, CancellationToken::new(), Some(&requester))
        .await
        .unwrap();
    assert!(dec.allowed);

    let captured = requester.captured.lock().await;
    assert_eq!(captured.len(), 1);
    let tc = &captured[0].tool_call;
    assert_eq!(tc.name.as_deref(), Some("workspace.edit_file"));
    assert_eq!(tc.title.as_deref(), Some("Edit src/lib.rs"));
    assert_eq!(tc.kind.as_deref(), Some("edit"));
    assert_eq!(
        tc.locations.as_ref().unwrap(),
        &vec![ToolCallLocation {
            path: "/repo/src/lib.rs".to_string(),
            line: Some(10),
        }]
    );

    let serialized = serde_json::to_value(tc).unwrap();
    assert_eq!(serialized["name"], "workspace.edit_file");
}

#[tokio::test]
async fn peek_mcp_decision_matches_check_without_dialog() {
    let cancel = CancellationToken::new();
    // Ask + nothing remembered: peek defers to the dialog path.
    let gate = PermissionGate::new(Some(AcpMode::Ask), None);
    assert!(gate
        .peek_mcp_decision("s1", Some(("fake", "update_record")), &cancel)
        .is_none());
    // Empty server: no effective scope, still defers.
    assert!(gate.peek_mcp_decision("s1", None, &cancel).is_none());
    // Remembered allow/deny settle in peek, identical to check.
    gate.remember(
        "s1",
        &mcp_scope("fake", Some("update_record")),
        RememberState::Allow,
    );
    gate.remember(
        "s1",
        &mcp_scope("fake", Some("process_item")),
        RememberState::Deny,
    );
    let allow = gate
        .peek_mcp_decision("s1", Some(("fake", "update_record")), &cancel)
        .unwrap();
    assert!(allow.allowed && allow.from_cache && allow.option_id == "allow_always");
    let deny = gate
        .peek_mcp_decision("s1", Some(("fake", "process_item")), &cancel)
        .unwrap();
    assert!(!deny.allowed && deny.from_cache && deny.option_id == "reject_always");
    // Server-scope fallback: remembering the server covers its tools.
    gate.remember("s2", &mcp_scope("fake", None), RememberState::Allow);
    let fallback = gate
        .peek_mcp_decision("s2", Some(("fake", "anything")), &cancel)
        .unwrap();
    assert!(fallback.allowed && fallback.from_cache);
    // FullAuto auto-approves before remembered deny, as check does.
    let auto = PermissionGate::new(Some(AcpMode::FullAuto), None);
    auto.remember(
        "s1",
        &mcp_scope("fake", Some("update_record")),
        RememberState::Deny,
    );
    let dec = auto
        .peek_mcp_decision("s1", Some(("fake", "update_record")), &cancel)
        .unwrap();
    assert!(dec.allowed && dec.auto_approved && dec.option_id == "auto_approved");
    // Cancellation wins over everything.
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let dec = auto
        .peek_mcp_decision("s1", Some(("fake", "update_record")), &cancelled)
        .unwrap();
    assert!(!dec.allowed && dec.cancelled && dec.option_id == "cancelled");
    // Cross-check peek vs check on the remembered-allow case.
    let mut req = PermissionRequest::new("s1", PermissionAction::McpTool, "t".to_string());
    req.scope = Some(mcp_scope("fake", Some("update_record")));
    let checked = gate.check(req, cancel.clone(), None).await.unwrap();
    assert_eq!(checked.allowed, allow.allowed);
    assert_eq!(checked.option_id, allow.option_id);
    assert_eq!(checked.from_cache, allow.from_cache);
}
