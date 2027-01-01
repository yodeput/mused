//! Subscribe-and-wake waiting for a Muse turn reply.
//!
//! `wait_reply` used to poll `chat.history` (limit 50) every poll
//! interval (1.5s by default) until a reply appeared, re-downloading and
//! re-parsing the same history window each time. [`ReplyWaiter`] instead
//! subscribes to `chat.subscribe` after the caller's baseline seq, wakes
//! on assistant/done events for the session, and only then collects
//! history once as the authoritative reply source. A slow safety poll
//! covers a silent subscription, and a failed/EOF subscription falls
//! back to the original poll cadence. Callers process each history
//! snapshot themselves (final collect, partial/commentary, incremental
//! ACP emission), so the same helper serves both.

use std::future::Future;
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;

use crate::error::MusedError;
use crate::gateway::{Subscription, SubscriptionNext};
use crate::media::{event_session_id, is_commentary_payload, is_main_stream_surface};

/// Live event stream the waiter can wake on (`chat.subscribe`).
pub trait WaitEventStream: Send {
    fn next_event(
        &mut self,
        timeout: Duration,
    ) -> impl Future<Output = Result<SubscriptionNext<Value>, MusedError>> + Send;

    fn close(&mut self) -> impl Future<Output = ()> + Send {
        async {}
    }
}

impl WaitEventStream for Subscription {
    fn next_event(
        &mut self,
        timeout: Duration,
    ) -> impl Future<Output = Result<SubscriptionNext<Value>, MusedError>> + Send {
        self.next_json(timeout)
    }

    fn close(&mut self) -> impl Future<Output = ()> + Send {
        Subscription::close(self);
        async {}
    }
}

/// One step of [`ReplyWaiter::next_history`].
pub enum ReplyWaitStep {
    /// A history snapshot to inspect. `final_snapshot` is true when the
    /// deadline has been reached: if this snapshot has no completed
    /// reply, the wait is over (still-running / timeout outcome).
    History {
        events: Vec<Value>,
        final_snapshot: bool,
    },
    /// The caller's cancellation check fired; no history was fetched.
    Cancelled,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WakeKind {
    /// Assistant/presentation activity: wake, but debounce repeat
    /// history fetches to the poll cadence.
    Assistant,
    /// Turn/message completion: wake and collect immediately.
    Done,
}

fn wake_kind(ev: &Value, session_id: Option<&str>, baseline: i64) -> Option<WakeKind> {
    if let (Some(want), Some(got)) = (session_id, event_session_id(ev).as_deref()) {
        if want != got {
            return None;
        }
    }
    let name = ev
        .get("event_name")
        .or_else(|| ev.get("event"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let payload = ev.get("payload").unwrap_or(ev);
    if !is_main_stream_surface(payload) {
        return None;
    }
    // Chat-event seq space (not the VM-global outer stream seq): drop
    // replayed events at or before the baseline the caller subscribed
    // after. Events without a chat seq are trusted to the subscription's
    // server-side filtering.
    let mut chat_seq = payload
        .get("chat_event_seq")
        .or_else(|| payload.get("message_seq"))
        .or_else(|| ev.get("chat_event_seq"))
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    if chat_seq == 0 && matches!(name.as_str(), "message.user" | "message.assistant") {
        chat_seq = payload.get("seq").and_then(|v| v.as_i64()).unwrap_or(0);
    }
    if chat_seq > 0 && chat_seq <= baseline {
        return None;
    }
    match name.as_str() {
        "message.assistant" | "delta.presentation" => Some(WakeKind::Assistant),
        "delta.message_done" => Some(if is_commentary_payload(payload) {
            WakeKind::Assistant
        } else {
            WakeKind::Done
        }),
        "delta.turn_done" | "chat.done" | "turn.completed" => Some(WakeKind::Done),
        "delta.task_status" | "task.status" => {
            let status = payload
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            matches!(
                status.as_str(),
                "completed"
                    | "complete"
                    | "done"
                    | "failed"
                    | "error"
                    | "cancelled"
                    | "canceled"
                    | "interrupted"
                    | "finished"
            )
            .then_some(WakeKind::Done)
        }
        _ => None,
    }
}

/// Safety-poll cadence while subscribed: an order of magnitude slower
/// than the poll fallback, bounded so a silent subscription still
/// catches up and a fast poll setting cannot spin history fetches.
fn safety_interval(poll_interval: Duration) -> Duration {
    (poll_interval * 10).clamp(Duration::from_millis(250), Duration::from_secs(15))
}

/// Subscribe-after-baseline reply waiter. See module docs.
pub struct ReplyWaiter<S: WaitEventStream> {
    sub: Option<S>,
    session_id: Option<String>,
    baseline: i64,
    deadline: Instant,
    poll_interval: Duration,
    safety_interval: Duration,
    next_safety: Instant,
    next_poll: Instant,
    pending_wake_at: Option<Instant>,
    last_fetch: Option<Instant>,
    final_done: bool,
}

impl<S: WaitEventStream> ReplyWaiter<S> {
    /// Start waiting: open the subscription (the caller builds it with
    /// `after_chat_event_seq = baseline`), falling back to polling if it
    /// fails, is cancelled, or does not open before the deadline. A zero
    /// timeout never subscribes; the first snapshot is the final one,
    /// matching the old poll loop's single history check.
    pub async fn start<Fut>(
        session_id: Option<&str>,
        baseline: i64,
        timeout: Duration,
        poll_interval: Duration,
        cancelled: impl Fn() -> bool,
        subscribe: Fut,
    ) -> Self
    where
        Fut: Future<Output = Result<S, MusedError>>,
    {
        let now = Instant::now();
        let deadline = now + timeout;
        let poll_interval = poll_interval.max(Duration::from_millis(5));
        let safety = safety_interval(poll_interval);
        // First safety check sooner than the steady cadence: it covers a
        // reply that completed before the subscription replayed it.
        let first_floor = Duration::from_secs(1).min(safety);
        let first_safety = (poll_interval * 4).max(first_floor).min(safety);
        let mut waiter = Self {
            sub: None,
            session_id: session_id.map(str::to_string),
            baseline,
            deadline,
            poll_interval,
            safety_interval: safety,
            next_safety: now + first_safety,
            next_poll: now,
            pending_wake_at: None,
            last_fetch: None,
            final_done: false,
        };
        if timeout.is_zero() || cancelled() {
            return waiter;
        }
        tokio::pin!(subscribe);
        loop {
            let now = Instant::now();
            if cancelled() || now >= deadline {
                return waiter;
            }
            let slice = (deadline - now).min(Duration::from_millis(250));
            tokio::select! {
                biased;
                result = &mut subscribe => {
                    if let Ok(sub) = result {
                        waiter.sub = Some(sub);
                    }
                    return waiter;
                }
                _ = tokio::time::sleep(slice) => {}
            }
        }
    }

    pub async fn close(&mut self) {
        if let Some(mut sub) = self.sub.take() {
            sub.close().await;
        }
    }

    async fn fetch<F, Fut>(&mut self, fetch: F) -> Result<ReplyWaitStep, MusedError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Vec<Value>, MusedError>>,
    {
        let events = fetch().await?;
        let done_at = Instant::now();
        self.last_fetch = Some(done_at);
        self.pending_wake_at = None;
        self.next_safety = done_at + self.safety_interval;
        self.next_poll = done_at + self.poll_interval;
        let final_snapshot = done_at >= self.deadline;
        if final_snapshot {
            self.final_done = true;
        }
        Ok(ReplyWaitStep::History {
            events,
            final_snapshot,
        })
    }

    /// Wait for the next reason to look at history (assistant/done wake,
    /// safety poll, poll-fallback tick, or deadline), then fetch one
    /// authoritative snapshot with `fetch`. Call again if the snapshot
    /// has no completed reply and was not final.
    pub async fn next_history<F, Fut>(
        &mut self,
        cancelled: impl Fn() -> bool,
        fetch: F,
    ) -> Result<ReplyWaitStep, MusedError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Vec<Value>, MusedError>>,
    {
        if self.final_done {
            return Ok(ReplyWaitStep::History {
                events: Vec::new(),
                final_snapshot: true,
            });
        }
        loop {
            if cancelled() {
                self.close().await;
                return Ok(ReplyWaitStep::Cancelled);
            }
            let now = Instant::now();
            if now >= self.deadline {
                // One final authoritative collect at the deadline: a reply
                // landing exactly then still completes, and partial /
                // commentary state is current for still-running callers.
                return self.fetch(fetch).await;
            }
            if self.sub.is_none() {
                // Poll fallback (subscribe failed/EOF/error): original
                // cadence, first check immediate.
                if now >= self.next_poll {
                    return self.fetch(fetch).await;
                }
                let slice = (self.next_poll - now)
                    .min(self.deadline - now)
                    .min(Duration::from_millis(250));
                tokio::time::sleep(slice).await;
                continue;
            }
            let mut wait_until = self.next_safety.min(self.deadline);
            if let Some(pending) = self.pending_wake_at {
                wait_until = wait_until.min(pending);
            }
            if now >= wait_until {
                return self.fetch(fetch).await;
            }
            let slice = (wait_until - now).min(Duration::from_millis(250));
            let next = {
                let sub = self.sub.as_mut().expect("subscription checked above");
                sub.next_event(slice).await
            };
            match next {
                Ok(SubscriptionNext::Timeout) => continue,
                Ok(SubscriptionNext::Eof) | Err(_) => {
                    self.close().await;
                    // Poll from here, without duplicating a just-fetched
                    // snapshot.
                    self.next_poll = match self.last_fetch {
                        Some(last) => (last + self.poll_interval).max(Instant::now()),
                        None => Instant::now(),
                    };
                }
                Ok(SubscriptionNext::Item(ev)) => {
                    let Some(kind) = wake_kind(&ev, self.session_id.as_deref(), self.baseline)
                    else {
                        continue;
                    };
                    // Coalesce an already-queued burst into one collect.
                    let mut kind = kind;
                    let mut stream_dead = false;
                    for _ in 0..64 {
                        let queued = {
                            let sub = self.sub.as_mut().expect("subscription checked above");
                            sub.next_event(Duration::ZERO).await
                        };
                        match queued {
                            Ok(SubscriptionNext::Item(ev)) => {
                                if wake_kind(&ev, self.session_id.as_deref(), self.baseline)
                                    == Some(WakeKind::Done)
                                {
                                    kind = WakeKind::Done;
                                }
                            }
                            Ok(SubscriptionNext::Timeout) => break,
                            Ok(SubscriptionNext::Eof) | Err(_) => {
                                stream_dead = true;
                                break;
                            }
                        }
                    }
                    if stream_dead {
                        self.close().await;
                    }
                    // Assistant wakes debounce to the poll cadence (a
                    // streaming turn emits many); done wakes collect now.
                    if kind == WakeKind::Assistant && !stream_dead {
                        if let Some(last) = self.last_fetch {
                            let earliest = last + self.poll_interval;
                            if Instant::now() < earliest {
                                self.pending_wake_at = Some(earliest);
                                continue;
                            }
                        }
                    }
                    return self.fetch(fetch).await;
                }
            }
        }
    }
}
