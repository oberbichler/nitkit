//! The review channel of one document: the queue that hands the user's
//! comments to the agent, who is waiting for them and what was delivered.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use tokio::sync::{Notify, watch};

use crate::app::Comment;
use crate::events::{Emitter, name};

/// After the first comment arrives, wait this long so a burst is delivered together.
const BATCH_GRACE: Duration = Duration::from_millis(300);

/// How a [`FeedbackQueue::wait`] ended.
#[derive(Debug, Clone, PartialEq)]
pub enum WaitOutcome<T> {
    /// Comments for the agent (removed from the queue).
    Items(Vec<T>),
    /// Nothing arrived within the timeout.
    TimedOut,
    /// The document was closed.
    Closed,
    /// A newer wait on the same queue took over. Older waits are stale – the
    /// agent abandoned them (cancelled tool call, restarted MCP server, …).
    Superseded,
    /// The agent cancelled the call (`notifications/cancelled`).
    Cancelled,
}

/// Queue between the viewer (producer) and the agent (consumer).
///
/// Only the most recent waiter may take comments: an agent never waits twice
/// for the same document at once, so an older waiter is always a leftover of an
/// abandoned call. Letting it drain the queue would hand comments to nobody.
#[derive(Debug)]
pub struct FeedbackQueue<T: Comment> {
    items: Mutex<Vec<T>>,
    /// Bumped on every change (push, close, new waiter). A `watch` channel never
    /// loses a wake-up: `changed()` completes if anything happened since the
    /// waiter last looked.
    signal: watch::Sender<u64>,
    listeners: AtomicUsize,
    closed: AtomicBool,
    /// Incremented by every new waiter; only the waiter holding the latest value drains.
    generation: AtomicU64,
}

impl<T: Comment> Default for FeedbackQueue<T> {
    fn default() -> Self {
        Self {
            items: Mutex::default(),
            signal: watch::channel(0).0,
            listeners: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            generation: AtomicU64::new(0),
        }
    }
}

impl<T: Comment> FeedbackQueue<T> {
    /// Add comments and wake up the waiting agent. A comment whose id is
    /// already queued replaces the queued one, so a double send (or a resend
    /// before the agent picked it up) reaches the agent once.
    pub fn push(&self, items: impl IntoIterator<Item = T>) {
        let mut queue = self.items.lock().unwrap();
        let mut added = false;
        for item in items {
            if let Some(queued) = queue.iter_mut().find(|q| q.id() == item.id()) {
                *queued = item;
            } else {
                queue.push(item);
            }
            added = true;
        }
        if added {
            drop(queue);
            self.wake();
        }
    }

    /// Put comments back at the front (they were taken but never delivered).
    pub fn push_front(&self, items: Vec<T>) {
        let mut queue = self.items.lock().unwrap();
        let ids: Vec<String> = items.iter().map(|i| i.id().to_owned()).collect();
        queue.retain(|q| !ids.iter().any(|id| id == q.id()));
        queue.splice(0..0, items);
        drop(queue);
        self.wake();
    }

    fn wake(&self) {
        self.signal.send_modify(|v| *v = v.wrapping_add(1));
    }

    /// Take all queued comments.
    pub fn drain(&self) -> Vec<T> {
        std::mem::take(&mut *self.items.lock().unwrap())
    }

    /// Number of queued comments.
    #[must_use]
    pub fn len(&self) -> usize {
        self.items.lock().unwrap().len()
    }

    /// Whether no comment is queued.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Release all waiting agents for good (the document was closed).
    pub fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.wake();
    }

    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Number of waits started so far (only grows; lets tests sync on a new waiter).
    #[cfg(test)]
    fn waits_started(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /// Number of agents currently blocked in [`Self::wait`].
    #[must_use]
    pub fn listeners(&self) -> usize {
        self.listeners.load(Ordering::SeqCst)
    }

    /// Wait until comments are available and take them. Ends early when the
    /// timeout elapses, the queue is closed, `cancel` is notified or a newer
    /// wait starts. `on_listen_start` runs once listening has started.
    pub async fn wait(
        &self,
        timeout: Duration,
        cancel: &Notify,
        on_listen_start: impl FnOnce(),
    ) -> WaitOutcome<T> {
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        // wake older waiters so they notice they are superseded
        self.wake();
        let mut changes = self.signal.subscribe();
        let _guard = ListenerGuard::new(self, on_listen_start);
        let current = || self.generation.load(Ordering::SeqCst) == generation;
        let deadline = tokio::time::Instant::now() + timeout;
        let cancelled = cancel.notified();
        tokio::pin!(cancelled);
        let mut waited = false;
        loop {
            // `changes` was marked as seen before these checks, so a push in between is not missed.
            if !current() {
                return WaitOutcome::Superseded;
            }
            if self.is_closed() {
                return WaitOutcome::Closed;
            }
            if !self.is_empty() {
                // Coalesce bursts pushed while actively waiting; comments already queued
                // when `wait` starts (or an immediate `timeout == 0` poll) return right away.
                if waited && !timeout.is_zero() {
                    let grace_deadline = tokio::time::Instant::now() + BATCH_GRACE;
                    loop {
                        tokio::select! {
                            () = tokio::time::sleep_until(grace_deadline) => break,
                            () = &mut cancelled => return WaitOutcome::Cancelled,
                            _ = changes.changed() => {
                                if !current() {
                                    return WaitOutcome::Superseded;
                                }
                                if self.is_closed() {
                                    return WaitOutcome::Closed;
                                }
                            }
                        }
                    }
                    if !current() {
                        return WaitOutcome::Superseded;
                    }
                    if self.is_closed() {
                        return WaitOutcome::Closed;
                    }
                }
                return WaitOutcome::Items(self.drain());
            }
            if timeout.is_zero() {
                return WaitOutcome::TimedOut;
            }
            waited = true;
            tokio::select! {
                _ = changes.changed() => {}
                () = &mut cancelled => return WaitOutcome::Cancelled,
                () = tokio::time::sleep_until(deadline) => {
                    if !current() {
                        return WaitOutcome::Superseded;
                    }
                    if self.is_closed() {
                        return WaitOutcome::Closed;
                    }
                    let items = self.drain();
                    return if items.is_empty() { WaitOutcome::TimedOut } else { WaitOutcome::Items(items) };
                }
            }
        }
    }
}

struct ListenerGuard<'a, T: Comment> {
    queue: &'a FeedbackQueue<T>,
}

impl<'a, T: Comment> ListenerGuard<'a, T> {
    fn new(queue: &'a FeedbackQueue<T>, on_start: impl FnOnce()) -> Self {
        queue.listeners.fetch_add(1, Ordering::SeqCst);
        on_start();
        Self { queue }
    }
}

impl<T: Comment> Drop for ListenerGuard<'_, T> {
    fn drop(&mut self) {
        self.queue.listeners.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Why `wait_for_feedback` returned without comments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitEnd {
    TimedOut,
    /// The user closed the tab: the review is over.
    Closed,
    /// The app quit (update, restart, logout) – not a sign the review is over.
    Quit,
    /// A newer `wait_for_feedback` for this document took over: from the
    /// same agent session (`by` is `None`) or from another one (its name, or
    /// "another agent").
    Superseded {
        by: Option<String>,
    },
    Cancelled,
}

/// Called whenever the channel's status changed (to refresh the UI).
pub type OnChange = Arc<dyn Fn() + Send + Sync>;

/// Who is waiting in `wait_for_feedback`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Waiter {
    /// Agent session id.
    pub client: Option<String>,
    /// Agent name for the UI.
    pub name: Option<String>,
}

/// Removes a waiter when its wait ends (also if the call is dropped) and emits
/// one consistent status update after both `listeners` and `waiters` are updated.
struct WaiterGuard<'a, T: Comment> {
    channel: &'a Channel<T>,
    token: u64,
}

impl<T: Comment> Drop for WaiterGuard<'_, T> {
    fn drop(&mut self) {
        self.channel
            .waiters
            .lock()
            .unwrap()
            .retain(|(t, _)| *t != self.token);
        (self.channel.on_change)();
    }
}

/// Delivered comments kept for `get_comments` (newest last).
const HISTORY_LIMIT: usize = 200;

/// Review channel of one document between the user and the agent.
///
/// `on_change` is called when an agent starts or stops waiting and when
/// comments are requeued. [`Self::push`] does not call it: the app reports
/// its own changes.
pub struct Channel<T: Comment> {
    doc_id: u64,
    queue: FeedbackQueue<T>,
    /// Comments already handed to the agent, so it can fetch full details later.
    history: Mutex<VecDeque<T>>,
    emitter: Arc<Emitter>,
    on_change: OnChange,
    /// Agents waiting, oldest first, with a token per wait.
    waiters: Mutex<Vec<(u64, Waiter)>>,
    /// The newest wait's agent: who superseded the older ones.
    latest_waiter: Mutex<Waiter>,
    next_wait: AtomicU64,
    /// Closed because the app quits, not because the user closed the document.
    quitting: AtomicBool,
}

impl<T: Comment> std::fmt::Debug for Channel<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Channel")
            .field("doc_id", &self.doc_id)
            .field("pending", &self.pending())
            .field("listeners", &self.listeners())
            .finish_non_exhaustive()
    }
}

impl<T: Comment> Channel<T> {
    /// The channel of the document `doc_id` (named in the events).
    #[must_use]
    pub fn new(doc_id: u64, emitter: Arc<Emitter>, on_change: OnChange) -> Self {
        Self {
            doc_id,
            queue: FeedbackQueue::default(),
            history: Mutex::default(),
            emitter,
            on_change,
            waiters: Mutex::default(),
            latest_waiter: Mutex::default(),
            next_wait: AtomicU64::new(0),
            quitting: AtomicBool::new(false),
        }
    }

    /// Add comments and wake up the waiting agent (see [`FeedbackQueue::push`]).
    pub fn push(&self, items: Vec<T>) {
        self.queue.push(items);
    }

    /// Block until the user sends feedback, `timeout` elapses, the document
    /// is closed, `cancel` fires or a newer wait for this document starts.
    /// `waiter` is the agent (shown in the UI; tells a superseded wait whether
    /// another agent took over).
    pub async fn wait_as(
        &self,
        timeout: Duration,
        cancel: &Notify,
        waiter: Waiter,
    ) -> Result<Vec<T>, WaitEnd> {
        let token = self.next_wait.fetch_add(1, Ordering::SeqCst);
        *self.latest_waiter.lock().unwrap() = waiter.clone();
        self.waiters.lock().unwrap().push((token, waiter.clone()));
        let guard = WaiterGuard {
            channel: self,
            token,
        };
        let outcome = self
            .queue
            .wait(timeout, cancel, || (self.on_change)())
            .await;
        // WaiterGuard::drop removes the waiter and emits one consistent status update
        drop(guard);
        let items = match outcome {
            WaitOutcome::Items(items) => items,
            WaitOutcome::TimedOut => return Err(WaitEnd::TimedOut),
            WaitOutcome::Closed if self.quitting.load(Ordering::SeqCst) => {
                return Err(WaitEnd::Quit);
            }
            WaitOutcome::Closed => return Err(WaitEnd::Closed),
            WaitOutcome::Superseded => {
                let latest = self.latest_waiter.lock().unwrap().clone();
                let by = (latest.client != waiter.client)
                    .then(|| latest.name.unwrap_or_else(|| "another agent".to_owned()));
                return Err(WaitEnd::Superseded { by });
            }
            WaitOutcome::Cancelled => return Err(WaitEnd::Cancelled),
        };
        {
            let mut history = self.history.lock().unwrap();
            history.extend(items.iter().cloned());
            let excess = history.len().saturating_sub(HISTORY_LIMIT);
            history.drain(..excess);
        }
        let ids: Vec<&str> = items.iter().map(Comment::id).collect();
        self.emitter.emit(
            name::FEEDBACK_DELIVERED,
            json!({ "doc": self.doc_id, "ids": ids }),
        );
        Ok(items)
    }

    /// Put comments back that were handed out but never reached the agent
    /// (an MCP task result nobody fetched). They come before newer comments.
    pub fn requeue(&self, items: Vec<T>) {
        if items.is_empty() || self.queue.is_closed() {
            return;
        }
        self.queue.push_front(items);
        (self.on_change)();
    }

    /// Delivered comments with these ids (latest version of each), in the requested order.
    #[must_use]
    pub fn delivered(&self, ids: &[String]) -> Vec<T> {
        let history = self.history.lock().unwrap();
        ids.iter()
            .filter_map(|id| history.iter().rev().find(|i| i.id() == id).cloned())
            .collect()
    }

    /// Show an agent message in the UI and mark comments as resolved.
    pub fn agent_message(&self, message: &str, resolved: &[String]) {
        self.emitter.emit(
            name::AGENT_MESSAGE,
            json!({ "doc": self.doc_id, "message": message, "resolved": resolved }),
        );
    }

    /// Stop because the app quits: waiting agents are told to come back.
    pub fn quit(&self) {
        self.quitting.store(true, Ordering::SeqCst);
        self.close();
    }

    /// Number of queued comments.
    #[must_use]
    pub fn pending(&self) -> usize {
        self.queue.len()
    }

    /// Number of agents currently blocked in [`Self::wait_as`].
    #[must_use]
    pub fn listeners(&self) -> usize {
        self.queue.listeners()
    }

    /// The agents waiting, oldest first.
    #[must_use]
    pub fn waiters(&self) -> Vec<Waiter> {
        let waiters = self.waiters.lock().unwrap();
        waiters.iter().map(|(_, w)| w.clone()).collect()
    }

    /// Number of waits started so far (only grows; lets tests sync on a new waiter).
    #[cfg(any(test, feature = "testkit"))]
    #[must_use]
    pub fn waits_started(&self) -> u64 {
        self.queue.generation.load(Ordering::SeqCst)
    }

    /// Release waiting agents for good (the document was closed).
    pub fn close(&self) {
        self.queue.close();
    }

    /// Whether [`Self::close`] or [`Self::quit`] was called.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.queue.is_closed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{RecordingSink, name};
    use serde_json::json;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    #[derive(Clone, Debug, PartialEq)]
    struct C(String);

    /// The id is everything before a `:`, so a test can tell two versions apart.
    impl Comment for C {
        fn id(&self) -> &str {
            self.0.split(':').next().unwrap()
        }
    }

    fn item(text: &str) -> C {
        C(text.into())
    }

    fn ids(outcome: &WaitOutcome<C>) -> Vec<&str> {
        match outcome {
            WaitOutcome::Items(items) => items.iter().map(Comment::id).collect(),
            other => panic!("expected items, got {other:?}"),
        }
    }

    async fn wait(q: &FeedbackQueue<C>, secs: u64) -> WaitOutcome<C> {
        q.wait(Duration::from_secs(secs), &Notify::new(), || {})
            .await
    }

    /// Start a waiter in the background and wait until it is listening.
    async fn spawn_waiter(
        q: &Arc<FeedbackQueue<C>>,
        cancel: Arc<Notify>,
    ) -> tokio::task::JoinHandle<WaitOutcome<C>> {
        // sync on the start counter: the listener count may not change net
        // when the new waiter immediately supersedes an older one
        let before = q.waits_started();
        let handle = tokio::spawn({
            let q = q.clone();
            async move { q.wait(Duration::from_secs(10), &cancel, || {}).await }
        });
        while q.waits_started() == before {
            tokio::task::yield_now().await;
        }
        handle
    }

    #[tokio::test]
    async fn returns_queued_items_immediately() {
        let q = FeedbackQueue::<C>::default();
        q.push([item("c1"), item("c2")]);
        assert_eq!(ids(&wait(&q, 5).await), ["c1", "c2"]);
        assert_eq!(q.len(), 0);
    }

    #[tokio::test]
    async fn a_comment_sent_twice_is_queued_once() {
        let q = FeedbackQueue::<C>::default();
        q.push([item("c1"), item("c2")]);
        q.push([item("c1:edited")]);
        q.push([item("c3"), item("c3")]);
        let WaitOutcome::Items(items) = wait(&q, 5).await else {
            panic!("expected items")
        };
        assert_eq!(
            items.iter().map(Comment::id).collect::<Vec<_>>(),
            ["c1", "c2", "c3"]
        );
        assert_eq!(items[0], item("c1:edited"));
    }

    #[tokio::test]
    async fn zero_timeout_does_not_block() {
        let q = FeedbackQueue::<C>::default();
        assert_eq!(wait(&q, 0).await, WaitOutcome::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn times_out_empty() {
        let q = FeedbackQueue::<C>::default();
        assert_eq!(wait(&q, 60).await, WaitOutcome::TimedOut);
    }

    #[tokio::test]
    async fn wakes_up_on_push_and_tracks_listeners() {
        let q = Arc::new(FeedbackQueue::<C>::default());
        let waiter = spawn_waiter(&q, Arc::new(Notify::new())).await;
        q.push([item("c7")]);
        assert_eq!(ids(&waiter.await.unwrap()), ["c7"]);
        assert_eq!(q.listeners(), 0);
    }

    /// Regression: an abandoned wait must not swallow comments meant for the agent's next call.
    #[tokio::test]
    async fn newer_wait_supersedes_older_ones() {
        let q = Arc::new(FeedbackQueue::<C>::default());
        let stale = spawn_waiter(&q, Arc::new(Notify::new())).await;
        let fresh = spawn_waiter(&q, Arc::new(Notify::new())).await;
        assert_eq!(stale.await.unwrap(), WaitOutcome::Superseded);
        q.push([item("c1")]);
        assert_eq!(ids(&fresh.await.unwrap()), ["c1"]);
        assert_eq!(q.listeners(), 0);
    }

    #[tokio::test]
    async fn cancelled_wait_leaves_comments_queued() {
        let q = Arc::new(FeedbackQueue::<C>::default());
        let cancel = Arc::new(Notify::new());
        let waiter = spawn_waiter(&q, cancel.clone()).await;
        cancel.notify_one();
        assert_eq!(waiter.await.unwrap(), WaitOutcome::Cancelled);
        assert_eq!(q.listeners(), 0);
        q.push([item("c2")]);
        assert_eq!(
            ids(&wait(&q, 1).await),
            ["c2"],
            "comments wait for the next call"
        );
    }

    #[tokio::test]
    async fn closing_releases_waiters() {
        let q = Arc::new(FeedbackQueue::<C>::default());
        let waiter = spawn_waiter(&q, Arc::new(Notify::new())).await;
        q.close();
        assert_eq!(waiter.await.unwrap(), WaitOutcome::Closed);
    }

    #[tokio::test]
    async fn supersede_and_close_break_batch_grace_immediately() {
        let q = Arc::new(FeedbackQueue::<C>::default());
        let first = spawn_waiter(&q, Arc::new(Notify::new())).await;
        q.push([item("c1")]);
        tokio::time::sleep(Duration::from_millis(15)).await;
        let t0 = std::time::Instant::now();
        let second = spawn_waiter(&q, Arc::new(Notify::new())).await;
        assert_eq!(first.await.unwrap(), WaitOutcome::Superseded);
        assert!(
            t0.elapsed() < Duration::from_millis(150),
            "superseded waiter must exit BATCH_GRACE immediately"
        );
        assert_eq!(ids(&second.await.unwrap()), ["c1"]);
    }

    #[tokio::test]
    async fn push_front_places_requeued_items_before_newer_ones() {
        let q = FeedbackQueue::<C>::default();
        q.push([item("c2")]);
        q.push_front(vec![item("c1")]);
        assert_eq!(ids(&wait(&q, 1).await), ["c1", "c2"]);
    }

    type Changes = Arc<AtomicUsize>;

    fn channel() -> (Arc<Channel<C>>, Arc<RecordingSink>, Changes) {
        let sink = Arc::new(RecordingSink::default());
        let emitter = Arc::new(Emitter::default());
        emitter.set(sink.clone());
        let changes = Changes::default();
        let on_change: OnChange = {
            let changes = changes.clone();
            Arc::new(move || {
                changes.fetch_add(1, Ordering::SeqCst);
            })
        };
        (Arc::new(Channel::new(1, emitter, on_change)), sink, changes)
    }

    fn agent(client: &str, name: Option<&str>) -> Waiter {
        Waiter {
            client: Some(client.into()),
            name: name.map(Into::into),
        }
    }

    async fn receive(channel: &Channel<C>, secs: u64) -> Result<Vec<C>, WaitEnd> {
        channel
            .wait_as(Duration::from_secs(secs), &Notify::new(), Waiter::default())
            .await
    }

    /// Start a wait in the background and wait until it is listening.
    async fn spawn_wait(
        channel: &Arc<Channel<C>>,
        waiter: Waiter,
    ) -> tokio::task::JoinHandle<Result<Vec<C>, WaitEnd>> {
        let before = channel.waits_started();
        let handle = tokio::spawn({
            let channel = channel.clone();
            async move {
                channel
                    .wait_as(Duration::from_secs(30), &Notify::new(), waiter)
                    .await
            }
        });
        while channel.waits_started() == before {
            tokio::task::yield_now().await;
        }
        handle
    }

    #[tokio::test]
    async fn channel_roundtrip_and_close() {
        let (channel, sink, _) = channel();
        channel.push(vec![item("c1")]);
        assert_eq!(channel.pending(), 1);
        assert_eq!(receive(&channel, 1).await, Ok(vec![item("c1")]));
        assert_eq!(channel.pending(), 0);
        assert_eq!(
            sink.last(name::FEEDBACK_DELIVERED),
            Some(json!({ "doc": 1, "ids": ["c1"] }))
        );
        assert_eq!(receive(&channel, 0).await, Err(WaitEnd::TimedOut));
        assert_eq!(channel.delivered(&["c1".into()]), [item("c1")]);

        channel.agent_message("done", &["c1".into()]);
        assert_eq!(
            sink.last(name::AGENT_MESSAGE),
            Some(json!({ "doc": 1, "message": "done", "resolved": ["c1"] }))
        );
        assert_eq!(sink.names(), ["feedback-delivered", "agent-message"]);

        let waiter = spawn_wait(&channel, Waiter::default()).await;
        assert!(!channel.is_closed());
        channel.close();
        assert!(channel.is_closed());
        assert_eq!(waiter.await.unwrap(), Err(WaitEnd::Closed));
    }

    #[tokio::test]
    async fn quit_tells_waiting_agents_to_come_back() {
        let (channel, _, _) = channel();
        let waiter = spawn_wait(&channel, Waiter::default()).await;
        channel.quit();
        assert!(channel.is_closed());
        assert_eq!(waiter.await.unwrap(), Err(WaitEnd::Quit));
    }

    #[tokio::test]
    async fn cancelled_wait_ends_as_cancelled() {
        let (channel, _, _) = channel();
        let cancel = Notify::new();
        cancel.notify_one();
        assert_eq!(
            channel
                .wait_as(Duration::from_secs(10), &cancel, Waiter::default())
                .await,
            Err(WaitEnd::Cancelled)
        );
        assert_eq!(channel.waiters(), []);
    }

    #[tokio::test]
    async fn superseded_wait_names_the_other_agent() {
        let (channel, _, _) = channel();
        let first = spawn_wait(&channel, agent("a", Some("Alpha"))).await;
        let same = spawn_wait(&channel, agent("a", Some("Alpha"))).await;
        assert_eq!(first.await.unwrap(), Err(WaitEnd::Superseded { by: None }));
        let other = spawn_wait(&channel, agent("b", Some("Beta"))).await;
        assert_eq!(
            same.await.unwrap(),
            Err(WaitEnd::Superseded {
                by: Some("Beta".into())
            })
        );
        let unnamed = spawn_wait(&channel, agent("c", None)).await;
        assert_eq!(
            other.await.unwrap(),
            Err(WaitEnd::Superseded {
                by: Some("another agent".into())
            })
        );
        channel.close();
        assert_eq!(unnamed.await.unwrap(), Err(WaitEnd::Closed));
    }

    #[tokio::test]
    async fn reports_waiting_agents_and_their_changes() {
        let (channel, _, changes) = channel();
        let waiter = spawn_wait(&channel, agent("a", Some("Alpha"))).await;
        while changes.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!(channel.listeners(), 1);
        assert_eq!(channel.waiters(), [agent("a", Some("Alpha"))]);
        channel.push(vec![item("c1")]);
        assert_eq!(waiter.await.unwrap(), Ok(vec![item("c1")]));
        assert_eq!(channel.listeners(), 0);
        assert_eq!(channel.waiters(), []);
        // listening started, waiter gone
        assert_eq!(changes.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn requeued_comments_come_first() {
        let (channel, _, changes) = channel();
        channel.push(vec![item("c2")]);
        channel.requeue(Vec::new());
        assert_eq!(changes.load(Ordering::SeqCst), 0);
        channel.requeue(vec![item("c1")]);
        assert_eq!(changes.load(Ordering::SeqCst), 1);
        assert_eq!(receive(&channel, 1).await, Ok(vec![item("c1"), item("c2")]));
    }

    #[tokio::test]
    async fn nothing_is_requeued_after_close() {
        let (channel, _, changes) = channel();
        channel.close();
        channel.requeue(vec![item("c1")]);
        assert_eq!(channel.pending(), 0);
        assert_eq!(changes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn history_keeps_the_latest_delivered_comments() {
        let (channel, _, _) = channel();
        let all: Vec<C> = (0..=HISTORY_LIMIT)
            .map(|i| item(&format!("c{i}")))
            .collect();
        channel.push(all);
        receive(&channel, 0).await.unwrap();
        channel.push(vec![item("c2:again")]);
        receive(&channel, 0).await.unwrap();
        assert_eq!(
            channel.delivered(&["c5".into(), "c2".into(), "c0".into(), "nope".into()]),
            [item("c5"), item("c2:again")]
        );
    }
}
