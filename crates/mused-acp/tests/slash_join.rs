//! Slash `/status` + `/usage` overlap tests: independent health/usage
//! calls join, output stays byte-identical, and `/usage` only overlaps
//! its health probe when the probe cannot wake a sleeping VM.
//! Fake backend only; no live account or network.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::{PermissionGate, PermissionRequester};
use mused_acp::protocol::SessionUpdate;
use mused_acp::slash::{handle_slash_command, SlashContext, SlashOutcome};
use mused_acp::streaming::{AcpClientSink, MuseBackend, MuseEventStream};
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::{resolve_paths, EnvMap, MusedError, MusedPaths, WorkspaceStateStore};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

struct FakeBackend {
    paths: MusedPaths,
    env: EnvMap,
    wont_wake: bool,
    usage_fails: bool,
    health_calls: AtomicUsize,
    usage_calls: AtomicUsize,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl FakeBackend {
    fn enter(&self) {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
    }
    fn leave(&self) {
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl MuseBackend for FakeBackend {
    async fn call_json(
        &self,
        method: &str,
        _path_params: Option<&HashMap<String, String>>,
        _body: Option<&Value>,
        _query: Option<&[(String, String)]>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError> {
        assert_eq!(method, "vm.health");
        self.health_calls.fetch_add(1, Ordering::SeqCst);
        self.enter();
        tokio::time::sleep(Duration::from_millis(60)).await;
        self.leave();
        Ok(json!({
            "status": "online",
            "resources": {
                "disk_total_bytes": 4_294_967_296u64,
                "disk_used_bytes": 1_073_741_824u64,
                "disk_available_bytes": 3_221_225_472u64
            }
        }))
    }

    async fn open_stream(
        &self,
        _method: &str,
        _body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(), MusedError> {
        Ok(())
    }

    async fn open_subscription(
        &self,
        _method: &str,
        _body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Box<dyn MuseEventStream>, MusedError> {
        Err(MusedError::Validation("no subscription in test".into()))
    }

    async fn download_raw(
        &self,
        _remote_path: &str,
        _dest: &Path,
        _max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        Ok(0)
    }

    async fn upload_file(
        &self,
        _local_path: &Path,
        _remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }

    async fn upload_bytes(
        &self,
        _raw: &[u8],
        _filename: &str,
        _remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }

    async fn fetch_usage(&self) -> Result<UsageInfo, MusedError> {
        self.usage_calls.fetch_add(1, Ordering::SeqCst);
        self.enter();
        tokio::time::sleep(Duration::from_millis(60)).await;
        self.leave();
        if self.usage_fails {
            return Err(MusedError::Auth("cookies expired".into()));
        }
        Ok(UsageInfo {
            plan_name: Some("Pro".into()),
            subscription_type: None,
            tier: json!("pro"),
            usage: UsageMetrics {
                state: Some(json!("ok")),
                percent_used: Some(json!(12)),
                resets_at: None,
                resets_in: Some("2h".into()),
                quota_status: None,
            },
            status_subtitle: None,
            usage_row_label: None,
            usage_row_value_label: Some(json!("0% used (31B tokens left)")),
            topup: TopupInfo {
                label: Some(json!("Additional tokens")),
                value_label: Some(json!("0% used (31B tokens left)")),
                balance: None,
                total: None,
                eligible: None,
            },
            agreement: None,
            raw: json!({}),
        })
    }

    fn health_probe_wont_wake(&self) -> bool {
        self.wont_wake
    }

    async fn check_auth(&self) -> (bool, Option<String>) {
        (true, None)
    }

    async fn wake_vm(&self) -> Result<Value, MusedError> {
        Ok(json!({"status": "ready"}))
    }

    async fn vm_id(&self) -> Option<String> {
        Some("vm-test-1".into())
    }

    async fn push_cwd(
        &self,
        _cwd: &Path,
        _store: &WorkspaceStateStore,
        _force: bool,
    ) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }

    async fn sync_skills(
        &self,
        _cwd: Option<&Path>,
        _names: Option<&[String]>,
    ) -> Result<Value, MusedError> {
        Ok(json!({
            "ok": true,
            "synced": ["alpha", "beta"],
            "files_uploaded": 1,
            "files_deleted": 2,
            "files_unchanged": 4
        }))
    }

    fn paths(&self) -> &MusedPaths {
        &self.paths
    }

    fn env(&self) -> Option<&EnvMap> {
        Some(&self.env)
    }
}

#[derive(Default)]
struct FakeSink {
    texts: Mutex<Vec<String>>,
}

#[async_trait]
impl AcpClientSink for FakeSink {
    async fn session_update(&self, _session_id: &str, update: SessionUpdate) {
        if let SessionUpdate::AgentMessageChunk { content } = update {
            self.texts.lock().await.push(content.text);
        }
    }

    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        None
    }

    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
}

struct Fixture {
    _tmp: TempDir,
    backend: Arc<FakeBackend>,
    sink: Arc<FakeSink>,
    permissions: Arc<PermissionGate>,
    store: WorkspaceStateStore,
    cwd: PathBuf,
}

fn fixture(wont_wake: bool, usage_fails: bool) -> Fixture {
    let tmp = TempDir::new().unwrap();
    let mut env: EnvMap = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        tmp.path().join("cfg").display().to_string(),
    );
    env.insert(
        "MUSED_DATA_DIR".into(),
        tmp.path().join("data").display().to_string(),
    );
    let backend = Arc::new(FakeBackend {
        paths: resolve_paths(Some(&env)),
        env,
        wont_wake,
        usage_fails,
        health_calls: AtomicUsize::new(0),
        usage_calls: AtomicUsize::new(0),
        in_flight: AtomicUsize::new(0),
        max_in_flight: AtomicUsize::new(0),
    });
    Fixture {
        store: WorkspaceStateStore::new(tmp.path().join("workspaces.json")),
        _tmp: tmp,
        backend,
        sink: Arc::new(FakeSink::default()),
        permissions: Arc::new(PermissionGate::new(None, None)),
        cwd: PathBuf::from("/bench/project"),
    }
}

impl Fixture {
    async fn run(&self, command: &str) -> String {
        let outcome = handle_slash_command(
            SlashContext {
                session_id: "acp-test-1",
                muse_session_id: "muse-test-1",
                cwd: Some(&self.cwd),
                mcp_bridge: None,
                backend: Arc::clone(&self.backend) as Arc<dyn MuseBackend>,
                sink: Arc::clone(&self.sink) as Arc<dyn AcpClientSink>,
                permissions: Arc::clone(&self.permissions),
                workspace_store: &self.store,
                cancel: CancellationToken::new(),
                context_snapshot: None,
                live_browser: None,
                last_browser_task_id: None,
                append_prompt: None,
                active_subagents: BTreeMap::new(),
            },
            command,
            "",
        )
        .await;
        assert!(matches!(outcome, SlashOutcome::Handled { .. }));
        self.sink.texts.lock().await.last().unwrap().clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_joins_health_and_usage_with_identical_output() {
    let fx = fixture(false, false);
    let text = fx.run("status").await;
    assert_eq!(
        fx.backend.max_in_flight.load(Ordering::SeqCst),
        2,
        "health and usage must overlap"
    );
    assert_eq!(fx.backend.health_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fx.backend.usage_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        text,
        "- **Session:** `acp-test-1`\n\
         - **Muse thread:** `muse-test-1`\n\
         - **Workspace:** `/bench/project`\n\
         - **Mode:** `ask`\n\
         - **VM ID:** `vm-test-1`\n\
         - **VM status:** online\n\
         - **Cloud disk:** 1.0 GB / 4.0 GB (25.0% used, 3.0 GB free)\n\
         - **Usage:** Pro (12% used, resets in 2h)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_joins_health_only_when_probe_cannot_wake() {
    // Safe probe: health overlaps usage, disk line present.
    let fx = fixture(true, false);
    let text = fx.run("usage").await;
    assert_eq!(fx.backend.max_in_flight.load(Ordering::SeqCst), 2);
    assert_eq!(fx.backend.health_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        text,
        "- **Plan:** Pro\n\
         - **Used:** 12%\n\
         - **Resets:** 2h\n\
         - **Top-up:** 0% used (31B tokens left)\n\
         - **Cloud disk:** 1.0 GB / 4.0 GB (25.0% used, 3.0 GB free)"
    );

    // Wake-unsafe probe: old sequential order, same output.
    let fx = fixture(false, false);
    let text2 = fx.run("usage").await;
    assert_eq!(fx.backend.max_in_flight.load(Ordering::SeqCst), 1);
    assert_eq!(fx.backend.health_calls.load(Ordering::SeqCst), 1);
    assert_eq!(text, text2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_failure_never_probes_health_when_it_could_wake() {
    let fx = fixture(false, true);
    let text = fx.run("usage").await;
    assert_eq!(
        fx.backend.health_calls.load(Ordering::SeqCst),
        0,
        "failed usage must not wake the VM for a discarded health result"
    );
    assert!(text.starts_with("Usage unavailable:"), "{text}");

    // Safe probe may already be in flight; output is still identical.
    let fx = fixture(true, true);
    let text2 = fx.run("usage").await;
    assert_eq!(fx.backend.health_calls.load(Ordering::SeqCst), 1);
    assert_eq!(text, text2);
}

#[tokio::test]
async fn sync_skills_says_how_many_files_it_deleted() {
    let fx = fixture(true, false);
    assert_eq!(
        fx.run("sync-skills").await,
        "Synced 2 skills (1 files uploaded, 2 deleted, 4 unchanged)."
    );
}
