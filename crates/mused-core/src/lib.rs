//! Core library for `mused`: Muse Noise-XX gateway, CDP auth, live usage,
//! streaming media/widget filters, workspace sync, projects, skills, and self-updater.

pub mod activity;
pub mod auth;
pub mod client;
pub mod config;
pub mod context_files;
pub mod error;
pub mod gateway;
pub mod hash;
pub mod media;
pub mod projects;
pub mod proto;
pub mod proxy;
pub mod skills;
pub mod updater;
pub mod usage;
pub mod wait_reply;
pub mod workspace;

/// Crate / workspace version string (from `Cargo.toml`).
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Compile-time target triple baked in by `build.rs`.
pub const TARGET_TRIPLE: &str = env!("MUSED_TARGET_TRIPLE");

pub use activity::{
    build_activity_snapshot, extract_activity_jobs, extract_activity_subagents,
    extract_activity_threads, extract_vm_activity, ActivityJob, ActivitySnapshot, ActivitySubagent,
    ActivityThread, BudgetClass, VmActivitySummary,
};
pub use auth::{
    auth_cookie_timestamps, auth_stored_vm_id, check_cookies_valid, connect_gateway,
    connect_gateway_with_token, connect_gateway_with_token_and_endpoints,
    discover_chromium_browser, discover_running_cdp, is_headless_environment, login_manual,
    login_via_cdp, logout, parse_manual_cookies, persist_auth_updates, persist_auth_vm_id,
    persist_refreshed_cookies, refresh_cookies, resolve_explicit_cdp_url, save_auth_file,
    spawn_cookie_keepalive, validate_cdp_ws_url, validate_cookies_with_token,
    validate_cookies_with_token_and_endpoints, wake_vm, wake_vm_with_endpoints, AuthStorePayload,
    CdpLoginOptions, CookieKeepaliveHandle, CookieRecord, LoginResult, LogoutResult,
    PersistOutcome, RefreshResult, DEFAULT_COOKIE_REFRESH_HOURS,
};
pub use client::{
    has_sensitive_keys, redact_sensitive, redact_sensitive_in_place, MuseClient, SendOptions,
};
pub use config::{
    atomic_write_json, atomic_write_text, cached_json_store_read, cached_json_store_update,
    ensure_private_dir, env_bool, env_float, env_int, file_lock, load_config, load_config_at,
    read_json_file, resolve_auth_path, resolve_cookies_path, resolve_paths, save_config,
    save_config_at, CachedStoreDisposition, EnvMap, MusedPaths, StoreContentHash, DEFAULT_ACCOUNT,
};
pub use context_files::{
    build_append_prompt, build_context_files_prompt, discover_context_files, resolve_append_prompt,
    AppendPromptResult, ContextFile, DEFAULT_APPEND_PROMPT_MAX_CHARS,
    DEFAULT_CONTEXT_FILES_MAX_CHARS, DEFAULT_CONTEXT_FILE_MAX_CHARS,
};
pub use error::MusedError;
pub use gateway::{
    build_no_redirect_http_client, fetch_access_token, fetch_access_token_with_cookies,
    fetch_hatch_token, fetch_hatch_token_with_cookies, fetch_session_info,
    fetch_session_info_with_cookies, hatch_headers, is_retryable_transport_error,
    is_service_unavailable, load_cookies, merge_cookie_header, parse_set_cookie_headers,
    DuplexReader, DuplexStream, DuplexWriter, Gateway, GatewayEndpoints, SetCookieUpdate,
    Subscription, SubscriptionNext, GATEWAY_HOST, MUSE_BASE_URL, NOISE_CHUNK_SIZE, USER_AGENT,
};
pub use hash::{sha256_file, sha256_files_parallel, sha256_hex, Sha256Stream, HASH_CONCURRENCY};
pub use media::{
    auto_download_limit, collect_turn_reply, collect_turn_reply_summary, compute_safe_remainder,
    download_dest_for, download_dir_for, download_file_bounded, download_reply_resources,
    event_session_id, event_session_id_ref, event_text, event_text_ref, extract_history_events,
    extract_history_events_owned, extract_transcript_text, extract_transcript_text_cow,
    extract_widget_choices, find_downloaded_file, find_downloaded_file_for_remote, format_size,
    guess_mime_type, has_turn_reply_or_streaming, history_max_seq, is_commentary_payload,
    is_main_stream_surface, is_reply, is_streaming_reply, latest_commentary_after,
    latest_streaming_reply, normalize_remote_path, parse_chat_event, parse_resources,
    payload_text_ref, read_download_index, record_downloaded_files, render_plain_text_choices,
    replace_widget_tokens, resources_maybe_present, upload_bytes_chunked, upload_file_chunked,
    widget_choices_maybe_present, ChoiceOption, ChoiceQuestion, DownloadedFileIndex,
    ParsedChatEvent, PlainTextChoiceStreamFilter, StreamTextDeduper, DEFAULT_MAX_AUTO_BYTES,
    DEFAULT_UPLOAD_CHUNK_BYTES, MEDIA_CONCURRENCY, MEDIA_DOWNLOAD_CONCURRENCY,
    MEDIA_UPLOAD_CONCURRENCY, NO_WIDGET_INSTRUCTIONS, STREAM_CAPABILITIES,
};
pub use projects::{ProjectEntry, ProjectStore};
pub use proto::{routes, service_id_for, RouteDef, SERVICE_IDS};
pub use skills::{
    build_skills_catalog_prompt, build_skills_catalog_prompt_arc, clear_local_skills_cache,
    discover_local_skills, discover_local_skills_cached, discover_local_skills_cached_limited,
    discover_local_skills_cached_metadata_arc, discover_local_skills_metadata,
    discover_local_skills_metadata_with_extras, discover_local_skills_with_extras,
    extract_skill_description_from_str, load_local_skill_text, sync_skills_to_vm, SkillInfo,
    DEFAULT_AUTO_SKILLS_MAX, REMOTE_SKILLS_MANIFEST, REMOTE_SKILLS_ROOT, SKILLS_SYNC_CONCURRENCY,
};
pub use updater::{
    check_for_update, detect_install_kind, expected_asset_name, extract_binary_from_archive,
    run_update, verify_sha256, InstallKind, ProgressCallback, UpdateApplyResult, UpdateCheckResult,
    UpdateOptions,
};
pub use usage::{
    discover_subscription_action_id, extract_disk_info, fetch_usage, format_reset_countdown,
    parse_rsc_subscription_response, DiskInfo, TopupInfo, UsageInfo, UsageMetrics,
    DEFAULT_SUBSCRIPTION_ACTION_ID,
};
pub use wait_reply::{ReplyWaitStep, ReplyWaiter, WaitEventStream};
pub use workspace::{
    build_repo_map, get_auto_push_max_bytes, get_direct_sync_limit, is_sensitive_root,
    is_syncable_project_dir, looks_like_unified_diff, parse_unified_diff_paths, patch_touches_git,
    project_slug, push_cwd_to_vm, scan_workspace_files, scan_workspace_preview,
    validate_and_apply_patch, PatchReport, WorkspaceFile, WorkspacePreviewFile,
    WorkspaceStateStore, DEFAULT_AUTO_PUSH_MAX_MB, DEFAULT_DIRECT_SYNC_LIMIT,
    DEFAULT_EXCLUDED_DIRS, PUSH_CWD_CONCURRENCY, SENSITIVE_HOME_SUBDIRS,
};
