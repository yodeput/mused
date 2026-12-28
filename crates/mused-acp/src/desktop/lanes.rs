//! Dedicated process/execution lanes for built-in `desktop.*` tools.
//!
//! Isolates desktop operations into independent, non-blocking execution lanes so slow screen
//! captures, live annotation updates, computer-use input/automation sequences, and audio
//! recordings never head-of-line block each other or starve the main ACP async runtime:
//!
//! - **`annotating` (`desktop:annotating`, thread `mused-annotate-lane`)**: live click-through
//!   desktop overlay updates (`desktop.annotate`).
//! - **`screen_capture` (`desktop:screen_capture`, thread `mused-capture-lane`)**: screen grabs,
//!   in-process crop/resize/JPEG/PNG encoding, and frame hashing (`desktop.screenshot`).
//! - **`computer_use` (`desktop:computer_use`, thread `mused-computer-use-lane`)**: serialized
//!   pointer/keyboard input, Wayland/Win32/macOS window control, semantic observe/act, clipboard,
//!   app launches, waits, and `run_steps`.
//! - **`audio` (`desktop:audio`, thread `mused-audio-lane`)**: system loopback and microphone
//!   recording (`desktop.listen`).

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Mutex as StdMutex};

use serde_json::{json, Value};
use tokio::sync::{oneshot, Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard};

use super::DESKTOP_SERVER_NAME;

/// Logical execution lane for a built-in `desktop.*` operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DesktopLane {
    /// Live transparent click-through desktop annotations (`desktop.annotate`).
    Annotating,
    /// Screen capture, crop/resize/encode, and frame hashing (`desktop.screenshot`).
    ScreenCapture,
    /// Interactive computer use: input, window focus, semantic observe/act, app launch, waits.
    ComputerUse,
    /// Desktop/mic audio recording (`desktop.listen`).
    Audio,
}

impl DesktopLane {
    /// Scheduler lane key used by the multi-tool dispatcher (`agent.rs`).
    pub const fn lane_id(self) -> &'static str {
        match self {
            Self::Annotating => "desktop:annotating",
            Self::ScreenCapture => "desktop:screen_capture",
            Self::ComputerUse => "desktop:computer_use",
            Self::Audio => "desktop:audio",
        }
    }

    /// Short human-readable lane name reported in `desktop.doctor`.
    pub const fn short_name(self) -> &'static str {
        match self {
            Self::Annotating => "annotating",
            Self::ScreenCapture => "screen_capture",
            Self::ComputerUse => "computer_use",
            Self::Audio => "audio",
        }
    }

    /// OS thread name for this lane's dedicated blocking worker.
    pub const fn worker_thread_name(self) -> &'static str {
        match self {
            Self::Annotating => "mused-annotate-lane",
            Self::ScreenCapture => "mused-capture-lane",
            Self::ComputerUse => "mused-computer-use-lane",
            Self::Audio => "mused-audio-lane",
        }
    }
}

/// Maps a `desktop.*` tool name (qualified or short) to its dedicated [`DesktopLane`].
pub fn desktop_tool_lane(tool_name: &str) -> DesktopLane {
    let short = tool_name
        .strip_prefix("desktop.")
        .unwrap_or(tool_name)
        .trim();
    match short {
        "annotate" => DesktopLane::Annotating,
        "screenshot" => DesktopLane::ScreenCapture,
        "listen" => DesktopLane::Audio,
        _ => DesktopLane::ComputerUse,
    }
}

/// Computes the concurrent execution lane key for the agent's multi-tool batch scheduler.
///
/// Built-in `desktop` tools split into separate concurrent lanes (`desktop:annotating`,
/// `desktop:screen_capture`, `desktop:computer_use`, `desktop:audio`), while calls targeting
/// the same lane remain strictly serialized in emitted order. Non-desktop MCP servers continue
/// using one lane per server name.
pub fn desktop_execution_lane_key(server: &str, tool: &str) -> String {
    if server == DESKTOP_SERVER_NAME {
        desktop_tool_lane(tool).lane_id().to_string()
    } else {
        server.to_string()
    }
}

type LaneJob = Box<dyn FnOnce() + Send + 'static>;

/// Persistent, lazy-started dedicated OS worker thread for one [`DesktopLane`].
///
/// Shuts down cleanly when dropped (closing the job channel exits the thread loop).
struct DedicatedLaneWorker {
    thread_name: &'static str,
    started: AtomicBool,
    tx: StdMutex<Option<mpsc::Sender<LaneJob>>>,
}

impl DedicatedLaneWorker {
    fn new(thread_name: &'static str) -> Self {
        Self {
            thread_name,
            started: AtomicBool::new(false),
            tx: StdMutex::new(None),
        }
    }

    fn is_started(&self) -> bool {
        self.started.load(Ordering::Acquire)
    }

    fn ensure_sender(&self) -> Result<mpsc::Sender<LaneJob>, String> {
        let mut guard = self
            .tx
            .lock()
            .map_err(|_| format!("{} worker lock poisoned", self.thread_name))?;
        if let Some(ref tx) = *guard {
            return Ok(tx.clone());
        }
        let (tx, rx) = mpsc::channel::<LaneJob>();
        let name = self.thread_name;
        std::thread::Builder::new()
            .name(name.to_string())
            .spawn(move || {
                while let Ok(job) = rx.recv() {
                    job();
                }
            })
            .map_err(|e| format!("failed spawning {name} worker thread: {e}"))?;
        self.started.store(true, Ordering::Release);
        *guard = Some(tx.clone());
        Ok(tx)
    }

    async fn run<F, R>(&self, f: F) -> Result<R, String>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let sender = self.ensure_sender()?;
        let (reply_tx, reply_rx) = oneshot::channel::<R>();
        let job: LaneJob = Box::new(move || {
            let result = f();
            let _ = reply_tx.send(result);
        });
        if sender.send(job).is_err() {
            // Worker exited unexpectedly; reset sender and retry once.
            if let Ok(mut g) = self.tx.lock() {
                *g = None;
            }
            self.started.store(false, Ordering::Release);
            return Err(format!("{} worker channel closed", self.thread_name));
        }
        reply_rx
            .await
            .map_err(|_| format!("{} worker panicked or dropped job", self.thread_name))
    }
}

struct LaneSlot {
    lane: DesktopLane,
    gate: AsyncMutex<()>,
    worker: DedicatedLaneWorker,
    active: AtomicUsize,
    completed: AtomicU64,
}

impl LaneSlot {
    fn new(lane: DesktopLane) -> Self {
        Self {
            lane,
            gate: AsyncMutex::new(()),
            worker: DedicatedLaneWorker::new(lane.worker_thread_name()),
            active: AtomicUsize::new(0),
            completed: AtomicU64::new(0),
        }
    }

    fn snapshot_json(&self) -> Value {
        json!({
            "lane_id": self.lane.lane_id(),
            "worker_thread": self.lane.worker_thread_name(),
            "worker_started": self.worker.is_started(),
            "isolation": "dedicated_thread",
            "active": self.active.load(Ordering::Acquire),
            "completed": self.completed.load(Ordering::Acquire),
        })
    }
}

/// RAII guard holding one lane's serialization gate and tracking live active/completed counts.
pub(crate) struct LaneGuard<'a> {
    slot: &'a LaneSlot,
    _guard: AsyncMutexGuard<'a, ()>,
}

impl Drop for LaneGuard<'_> {
    fn drop(&mut self) {
        self.slot.active.fetch_sub(1, Ordering::AcqRel);
        self.slot.completed.fetch_add(1, Ordering::AcqRel);
    }
}

/// Per-session isolated execution lanes for `BuiltInDesktop`.
pub struct DesktopLanes {
    annotating: LaneSlot,
    screen_capture: LaneSlot,
    computer_use: LaneSlot,
    audio: LaneSlot,
}

impl Default for DesktopLanes {
    fn default() -> Self {
        Self::new()
    }
}

impl DesktopLanes {
    pub fn new() -> Self {
        Self {
            annotating: LaneSlot::new(DesktopLane::Annotating),
            screen_capture: LaneSlot::new(DesktopLane::ScreenCapture),
            computer_use: LaneSlot::new(DesktopLane::ComputerUse),
            audio: LaneSlot::new(DesktopLane::Audio),
        }
    }

    fn slot(&self, lane: DesktopLane) -> &LaneSlot {
        match lane {
            DesktopLane::Annotating => &self.annotating,
            DesktopLane::ScreenCapture => &self.screen_capture,
            DesktopLane::ComputerUse => &self.computer_use,
            DesktopLane::Audio => &self.audio,
        }
    }

    /// Acquires exclusive execution on `lane` without blocking any other [`DesktopLane`].
    pub(crate) async fn acquire(&self, lane: DesktopLane) -> LaneGuard<'_> {
        let slot = self.slot(lane);
        let guard = slot.gate.lock().await;
        slot.active.fetch_add(1, Ordering::AcqRel);
        LaneGuard {
            slot,
            _guard: guard,
        }
    }

    /// Executes a blocking closure on the dedicated OS worker thread owned by `lane`.
    pub async fn run_blocking<F, R>(&self, lane: DesktopLane, f: F) -> Result<R, String>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.slot(lane).worker.run(f).await
    }

    /// Returns a diagnostic snapshot of all four desktop lanes for `desktop.doctor`.
    pub fn snapshot_json(&self) -> Value {
        json!({
            "annotating": self.annotating.snapshot_json(),
            "screen_capture": self.screen_capture.snapshot_json(),
            "computer_use": self.computer_use.snapshot_json(),
            "audio": self.audio.snapshot_json(),
        })
    }
}
