//! Temporary live previews, recipient stop controls and durable final delivery.
//!
//! A preview is never an observed message. The final screen must create a new
//! message and is committed through the ordinary engine outbox. A stop admitted
//! before that commit prevents it; a later stop cannot recall a committed send.
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::{Future, poll_fn},
    num::NonZeroI64,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::Poll,
    time::Duration,
};

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{Notify, futures::OwnedNotified, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use crate::{
    engine::{Engine, EngineError, Transition},
    event::EventId,
    inbox::EventFence,
    model::{BotId, BoundedFrame, MessageId, Peer, Scope, Screen, Target},
    rate::{Deadline, RateController},
    store::{InboxView, OperationId, Record, RecordView, StorageBudget, StoreError, WriteDeadline},
    text::Text,
    time::{Clock, before_deadline, sleep_full, sleep_until},
    transport::TransportError,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    pub can_stop: bool,
    /// Keeps the preview temporarily when stopped; it does not persist a message.
    pub keep_on_stop: bool,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            can_stop: true,
            keep_on_stop: false,
        }
    }
}

/// One persisted live draft, bound to the render generation that created it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Attempt {
    pub id: NonZeroI64,
    pub generation: u64,
    pub stopped: bool,
}

#[derive(Debug, Clone)]
pub struct Session {
    pub scope: Scope,
    pub generation: u64,
    /// Reuse only for the same generation attempt, never for a new user request.
    pub id: NonZeroI64,
    pub options: Options,
}
impl Session {
    /// Standalone generation. Persist this ID yourself if the producer can resume.
    pub fn new(scope: Scope, generation: u64) -> Self {
        Self {
            scope,
            generation,
            id: Self::new_id(),
            options: Options::default(),
        }
    }

    fn new_id() -> NonZeroI64 {
        NonZeroI64::new(OperationId::default().random_id()).expect("nonzero operation ID")
    }

    /// Allocate an ID and record its generation in the current inbox occurrence.
    /// Retries reuse both without writing. A newer render generation makes the
    /// original attempt stale; it cannot be moved onto the new screen.
    /// An attempt already stopped by the recipient returns `GenerationStopped`.
    /// `IntentCommitted` means this event already committed a render intent;
    /// recover/resolve that journal instead of regenerating a preview.
    pub async fn for_event(
        engine: &Engine,
        context: &crate::runtime::Context,
    ) -> Result<Self, Error> {
        let scope = &context.envelope.scope;
        validate_scope(scope)?;
        let clock = Clock::new();
        let budget = StorageBudget::new(
            Duration::from_secs(10),
            "draft identity allocation timed out",
        )?;
        let repository = engine.repository();
        let memory = repository.memory();
        let mut candidate = None;
        let identity = 'allocate: {
            for _ in 0..64 {
                let record = budget
                    .read_cancellable(
                        repository.load_record_proposal(scope, memory),
                        &context.cancel,
                        || Error::Cancelled,
                    )
                    .await?
                    .ok_or(StoreError::LeaseLost)?;
                let view = record.view();
                let lease = view.inbox.authorize_commit(
                    context.fence,
                    Some(&context.envelope.id),
                    clock.now(),
                )?;
                if view.state.applied_events.contains(&context.envelope.id) {
                    break 'allocate None;
                }
                let expires_at = lease.expires_at_ms;
                let generation = view.state.generation;
                if let Some(attempt) = view.inbox.queue[0].draft {
                    break 'allocate Some((attempt, generation, expires_at));
                }
                let id = *candidate.get_or_insert_with(Self::new_id);
                let attempt = Attempt {
                    id,
                    generation,
                    stopped: view.inbox.draft_stopped(scope, id),
                };
                let deadline = WriteDeadline::from_clock(&clock, expires_at)?;
                let (expected, mut inbox) = record.into_inbox();
                inbox.queue[0].draft = Some(attempt);
                if context.cancel.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                // The receipt and inbox were observed together; only a definite
                // CAS miss allows a fresh decision. Don't cancel a dispatched write.
                if repository
                    .write_inbox(scope, expected, &mut inbox, Some(deadline), budget)
                    .await?
                {
                    break 'allocate Some((attempt, generation, expires_at));
                }
                tokio::task::yield_now().await;
            }
            return Err(StoreError::Conflict.into());
        };
        if context.cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        budget.check()?;
        let (attempt, current_generation, expires_at) = identity.ok_or(Error::IntentCommitted)?;
        if clock.now() >= expires_at {
            return Err(StoreError::LeaseLost.into());
        }
        if attempt.generation != current_generation {
            return Err(EngineError::Stale {
                expected: attempt.generation,
                actual: current_generation,
            }
            .into());
        }
        if attempt.stopped {
            return Err(StoreError::GenerationStopped.into());
        }
        Ok(Self {
            scope: scope.clone(),
            generation: attempt.generation,
            id: attempt.id,
            options: Options::default(),
        })
    }
}

pub trait DraftTransport: Send + Sync + 'static {
    /// Check transport-specific destination and session constraints.
    fn validate_session(&self, session: &Session) -> Result<(), TransportError>;

    /// Validate and prepare one attempt without I/O. The returned future may
    /// be dropped unpolled. Once polled, replacing the same temporary preview
    /// is safe after a lost reply.
    fn prepare<'a>(
        &'a self,
        session: &'a Session,
        text: &'a Text,
    ) -> Result<BoxFuture<'a, Result<(), TransportError>>, TransportError>;

    /// Like [`Self::prepare`], for structured previews.
    fn prepare_rich<'a>(
        &'a self,
        _session: &'a Session,
        _rich: &'a crate::rich::RichMessage,
    ) -> Result<BoxFuture<'a, Result<(), TransportError>>, TransportError> {
        Err(TransportError::Unsupported(
            "rich drafts are unavailable on this transport".into(),
        ))
    }
}

pub fn validate_rich(
    session: &Session,
    rich: &crate::rich::RichMessage,
) -> Result<(), TransportError> {
    validate_session(session)?;
    rich.inspect_context(&session.scope, false, true, None, true)
        .map(|_| ())
        .map_err(|e| TransportError::Invalid(e.to_string()))
}

pub(crate) fn recipient(target: &Target) -> Option<crate::model::UserId> {
    match target {
        Target::Chat {
            peer: Peer::User(user),
            business_connection: None,
            direct_topic: None,
            native_topic: None,
            ..
        } if *user > 0 => Some(crate::model::UserId(*user)),
        _ => None,
    }
}

fn validate_scope(scope: &Scope) -> Result<(), TransportError> {
    scope
        .validate()
        .map_err(|e| TransportError::Invalid(e.to_string()))?;
    let Some(user) = recipient(&scope.target) else {
        return Err(TransportError::Unsupported(
            "live drafts require a private bot chat".into(),
        ));
    };
    if scope.owner.is_some_and(|owner| owner != user) {
        return Err(TransportError::Invalid(
            "draft owner differs from its recipient".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_session(session: &Session) -> Result<(), TransportError> {
    validate_scope(&session.scope)?;
    if session.options.keep_on_stop && !session.options.can_stop {
        return Err(TransportError::Invalid(
            "keep_on_stop requires can_stop".into(),
        ));
    }
    Ok(())
}

pub fn validate(session: &Session, text: &Text) -> Result<(), TransportError> {
    validate_session(session)?;
    text.validate(4096, true)
        .and_then(|_| text.validate_dates_at(crate::text::unix_now()))
        .map_err(|e| TransportError::Invalid(e.to_string()))
}

#[derive(Debug, Clone)]
pub struct Config {
    pub min_interval: Duration,
    /// Refresh interval measured from the start of the last confirmed attempt.
    pub refresh_interval: Duration,
    pub check_interval: Duration,
    pub io_timeout: Duration,
    /// Maximum MessagePack bytes of one frame, independently of its wire request.
    pub max_frame_bytes: usize,
    /// Consecutive failed preview attempts allowed for one revision, including quota denials.
    pub max_attempts: u32,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            min_interval: Duration::from_secs(1),
            refresh_interval: Duration::from_secs(10),
            check_interval: Duration::from_millis(250),
            io_timeout: Duration::from_secs(30),
            max_frame_bytes: 256 * 1024,
            max_attempts: 4,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("event already has a committed render intent; recover existing work")]
    IntentCommitted,
    #[error(transparent)]
    Engine(#[from] EngineError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Rate(crate::rate::Error),
    #[error("invalid live draft: {0}")]
    Invalid(String),
    #[error("live draft revisions must strictly increase")]
    StaleRevision,
    #[error("live draft publisher is closed")]
    Closed,
    #[error("live draft cancelled")]
    Cancelled,
    #[error("all publishers dropped without a final message")]
    Incomplete,
    #[error("another live draft is active in this chat/topic")]
    Busy,
    #[error("live draft peer capacity exhausted")]
    Capacity,
}

type PeerKey = (BotId, i64);
const SHORT_WINDOW: Duration = Duration::from_secs(5);
const LONG_WINDOW: Duration = Duration::from_secs(30);

impl From<crate::rate::Error> for Error {
    fn from(error: crate::rate::Error) -> Self {
        match error {
            crate::rate::Error::Cancelled => Self::Cancelled,
            error => Self::Rate(error),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Call {
    at: Instant,
    thread: Option<MessageId>,
}

#[derive(Debug)]
struct SlotWait {
    ready: Instant,
    refunded: OwnedNotified,
}

impl SlotWait {
    async fn wait(self) {
        tokio::select! {
            _ = self.refunded => {},
            _ = sleep_until(self.ready) => {},
        }
    }
}

#[derive(Default)]
struct Window {
    calls: VecDeque<Call>,
    refunded: Option<Arc<Notify>>,
}

impl Window {
    fn next_slot(&self, now: Instant) -> Instant {
        let len = self.calls.len();
        let mut ready = now;
        if len >= 40 {
            ready = ready.max(self.calls[len - 40].at + LONG_WINDOW);
        }
        if len >= 20 {
            ready = ready.max(self.calls[len - 20].at + SHORT_WINDOW);
        }
        ready
    }

    fn wait_until(&mut self, ready: Instant) -> SlotWait {
        // Snapshot the notification generation under the same lock as the
        // window. A refund before the first poll still wakes this waiter.
        let refunded = self.refunded.get_or_insert_with(|| Arc::new(Notify::new()));
        SlotWait {
            ready,
            refunded: refunded.clone().notified_owned(),
        }
    }

    fn prune(&mut self, now: Instant) {
        while self
            .calls
            .front()
            .is_some_and(|call| now.duration_since(call.at) >= LONG_WINDOW)
        {
            self.calls.pop_front();
        }
    }
}

#[derive(Default)]
struct RegisteredPeer {
    topics: BTreeSet<Option<MessageId>>,
    window: Arc<Mutex<Window>>,
}

#[derive(Default)]
struct Windows {
    peers: BTreeMap<PeerKey, RegisteredPeer>,
    // Only inactive peers with call history. The oldest last call is the
    // first window whose entire quota history can expire.
    idle: BTreeSet<(Instant, PeerKey)>,
    active: usize,
}

/// Share between all draft workers for an account. Limits are per peer across
/// topics: 20 potentially dispatched attempts / 5 seconds and 40 / 30 seconds.
/// Idle windows expire after 30 seconds; tracked peers and active sessions share
/// the configured bound. Across processes, partition draft ownership by peer;
/// the in-process limiter is not a distributed quota.
pub struct Controller {
    rate: Arc<RateController>,
    max_peers: usize,
    // Registration and eviction own this directory. Dispatch and refunds
    // lock only the peer window, never the directory.
    windows: Mutex<Windows>,
}
impl Controller {
    pub fn new(rate: Arc<RateController>, max_peers: usize) -> Result<Self, Error> {
        if max_peers == 0 {
            return Err(Error::Invalid("positive peer capacity required".into()));
        }
        Ok(Self {
            rate,
            max_peers,
            windows: Mutex::new(Windows::default()),
        })
    }

    fn register(self: &Arc<Self>, session: &Session) -> Result<Registration, Error> {
        let Target::Chat {
            peer: Peer::User(user),
            thread,
            ..
        } = session.scope.target
        else {
            return Err(Error::Invalid("private chat required".into()));
        };
        let key = (session.scope.bot, user);
        let mut windows = self
            .windows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let current = windows.peers.get(&key);
        if current.is_some_and(|peer| peer.topics.contains(&thread)) {
            return Err(Error::Busy);
        }
        if windows.active >= self.max_peers {
            return Err(Error::Capacity);
        }
        if let Some(current) = current {
            if current.topics.is_empty() {
                let last_call = current
                    .window
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .calls
                    .back()
                    .expect("idle peer has call history")
                    .at;
                let removed = windows.idle.remove(&(last_call, key));
                debug_assert!(removed);
            }
        } else if windows.peers.len() >= self.max_peers {
            let now = Instant::now();
            if !windows
                .idle
                .first()
                .is_some_and(|(last_call, _)| now.duration_since(*last_call) >= LONG_WINDOW)
            {
                return Err(Error::Capacity);
            }
            // A new registration needs one slot. Leave other idle windows
            // indexed so their later reclamation never requires a scan.
            let (_, expired) = windows.idle.pop_first().expect("expired idle peer");
            windows.peers.remove(&expired);
        }
        let peer = windows.peers.entry(key).or_default();
        peer.topics.insert(thread);
        let window = peer.window.clone();
        windows.active += 1;
        Ok(Registration {
            controller: self.clone(),
            key,
            thread,
            window,
        })
    }
}

struct Registration {
    controller: Arc<Controller>,
    key: PeerKey,
    thread: Option<MessageId>,
    window: Arc<Mutex<Window>>,
}

impl Registration {
    fn window(&self) -> std::sync::MutexGuard<'_, Window> {
        self.window
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn blocked(&self) -> Option<SlotWait> {
        let mut window = self.window();
        let now = Instant::now();
        let ready = window.next_slot(now);
        (ready > now).then(|| window.wait_until(ready))
    }

    fn reserve(&self) -> Option<Reservation<'_>> {
        let mut window = self.window();
        let now = Instant::now();
        window.prune(now);
        if window.next_slot(now) > now {
            return None;
        }
        let call = Call {
            at: now,
            thread: self.thread,
        };
        window.calls.push_back(call);
        Some(Reservation {
            registration: self,
            call,
            polled: false,
        })
    }

    fn refund(&self, call: Call) {
        let notify = {
            let mut window = self.window();
            // Only the latest attempt for a topic can be in flight. Other
            // topics may have reserved a slot at the same instant.
            let Some(index) = window.calls.iter().rposition(|&entry| entry == call) else {
                return; // The time window has already discarded this attempt.
            };
            let now = Instant::now();
            let before = window.next_slot(now);
            window.calls.remove(index);
            if window.next_slot(now) < before {
                window.refunded.clone()
            } else {
                None
            }
        };
        if let Some(notify) = notify {
            notify.notify_waiters();
        }
    }
}

struct Reservation<'a> {
    registration: &'a Registration,
    call: Call,
    polled: bool,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !self.polled {
            self.registration.refund(self.call);
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut windows = self
            .controller
            .windows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let peer = windows
            .peers
            .get_mut(&self.key)
            .expect("active registration");
        let removed = peer.topics.remove(&self.thread);
        debug_assert!(removed);
        let inactive = peer.topics.is_empty();
        windows.active -= 1;
        if inactive {
            // Only the last topic needs the history. Lock order is directory
            // then window; no path acquires the directory from a window.
            let last_call = self.window().calls.back().map(|call| call.at);
            if let Some(last_call) =
                last_call.filter(|&call| Instant::now().duration_since(call) < LONG_WINDOW)
            {
                windows.idle.insert((last_call, self.key));
            } else {
                windows.peers.remove(&self.key);
            }
        }
    }
}

enum Preview {
    Text(Text),
    Rich(crate::rich::RichMessage),
}
enum Content {
    Preview(Preview),
    Final(BoundedFrame),
}
struct Frame {
    revision: u64,
    final_update: bool,
    content: Mutex<Option<Content>>,
}
impl Frame {
    fn take_content(&self) -> Option<Content> {
        self.content
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    fn take_final(&self) -> Option<(u64, BoundedFrame)> {
        if !self.final_update {
            return None;
        }
        let Some(Content::Final(screen)) = self.take_content() else {
            unreachable!("the final frame has not been consumed");
        };
        Some((self.revision, screen))
    }
}

async fn wait_for_final(receiver: &mut watch::Receiver<Option<Frame>>) -> Result<(), Error> {
    loop {
        if receiver
            .borrow_and_update()
            .as_ref()
            .is_some_and(|frame| frame.final_update)
        {
            return Ok(());
        }
        // Check the task budget for each partial, not just when entering
        // the wait, so steady publication cannot monopolize one poll.
        receiver.changed().await.map_err(|_| Error::Incomplete)?;
    }
}

fn preview_superseded(
    receiver: &watch::Receiver<Option<Frame>>,
    revision: u64,
) -> Result<bool, Error> {
    let latest = receiver.borrow();
    let frame = latest.as_ref().expect("selected preview");
    if !frame.final_update && receiver.is_closed() {
        return Err(Error::Incomplete);
    }
    Ok(frame.revision > revision)
}

#[derive(Clone)]
pub struct Publisher {
    sender: watch::Sender<Option<Frame>>,
    max_bytes: usize,
    cancel: CancellationToken,
}
impl Publisher {
    pub fn update(&self, revision: u64, text: Text) -> Result<(), Error> {
        self.publish(revision, false, || {
            text.validate(4096, true)
                .map_err(|e| Error::Invalid(e.to_string()))?;
            crate::codec::binary::serialized_size(&text, self.max_bytes)
                .map_err(|e| Error::Invalid(e.to_string()))?;
            Ok(Content::Preview(Preview::Text(text)))
        })
    }
    pub fn update_rich(&self, revision: u64, rich: crate::rich::RichMessage) -> Result<(), Error> {
        self.publish(revision, false, || {
            rich.validate(true)
                .map_err(|e| Error::Invalid(e.to_string()))?;
            crate::codec::binary::serialized_size(&rich, self.max_bytes)
                .map_err(|e| Error::Invalid(e.to_string()))?;
            Ok(Content::Preview(Preview::Rich(rich)))
        })
    }
    /// Stage a final screen. The worker requires a new send in the prepared render plan.
    pub fn finish(&self, revision: u64, screen: Screen) -> Result<(), Error> {
        self.publish(revision, true, || {
            let screen = BoundedFrame::new(screen, self.max_bytes).map_err(Error::Invalid)?;
            Ok(Content::Final(screen))
        })
    }
    /// Pass this token to the model/search task so Stop also cancels generation.
    pub fn cancellation(&self) -> CancellationToken {
        self.cancel.clone()
    }
    fn check_revision(&self, latest: Option<&Frame>, revision: u64) -> Result<(), Error> {
        if self.cancel.is_cancelled()
            || self.sender.is_closed()
            || latest.is_some_and(|frame| frame.final_update)
        {
            return Err(Error::Closed);
        }
        if latest.is_some_and(|frame| frame.revision >= revision) {
            return Err(Error::StaleRevision);
        }
        Ok(())
    }

    fn publish(
        &self,
        revision: u64,
        final_update: bool,
        content: impl FnOnce() -> Result<Content, Error>,
    ) -> Result<(), Error> {
        // Release the read guard before validating or dropping any payload.
        let eligibility = {
            let latest = self.sender.borrow();
            self.check_revision(latest.as_ref(), revision)
        };
        eligibility?;
        if revision == u64::MAX && !final_update {
            return Err(Error::Invalid("maximum revision must be final".into()));
        }
        let content = content()?;
        let mut proposed = Some(Frame {
            revision,
            final_update,
            content: Mutex::new(Some(content)),
        });
        let mut result = Ok(());
        self.sender.send_if_modified(|latest| {
            // Another publisher may have advanced or finalized during validation.
            if let Err(error) = self.check_revision(latest.as_ref(), revision) {
                result = Err(error);
                return false;
            }
            // Release the displaced payload outside the channel lock.
            std::mem::swap(latest, &mut proposed);
            true
        });
        result
    }
}

struct EventBinding {
    id: EventId,
    fence: EventFence,
}

#[derive(Clone, Copy)]
struct CheckedDraft {
    // None distinguishes an absent row from a newly inserted version zero.
    version: Option<u64>,
    expires_at_ms: Option<u64>,
}

pub struct Worker {
    engine: Engine,
    transport: Arc<dyn DraftTransport>,
    session: Session,
    config: Config,
    registration: Registration,
    receiver: watch::Receiver<Option<Frame>>,
    cancel: CancellationToken,
    event: Option<EventBinding>,
    begin_conversation: bool,
    clock: Clock,
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.cancel.cancel();
        let pending = self
            .receiver
            .borrow()
            .as_ref()
            .and_then(Frame::take_content);
        drop(pending);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub final_revision: u64,
    pub generation: u64,
    pub previews_sent: u64,
}

/// Create a standalone draft. No task is spawned; supervise [`Worker::run`]
/// and the producer together. For a runtime event, use [`channel_for_event`].
pub fn channel(
    engine: Engine,
    transport: Arc<dyn DraftTransport>,
    controller: Arc<Controller>,
    session: Session,
    config: Config,
    cancel: &CancellationToken,
) -> Result<(Publisher, Worker), Error> {
    validate_session(&session)?;
    transport.validate_session(&session)?;
    if [
        config.min_interval,
        config.refresh_interval,
        config.check_interval,
        config.io_timeout,
    ]
    .iter()
    .any(|d| d.is_zero() || Instant::now().checked_add(*d).is_none())
        || config.refresh_interval < config.min_interval
        || config.refresh_interval >= Duration::from_secs(30)
        || config.max_frame_bytes == 0
        || config.max_attempts == 0
    {
        return Err(Error::Invalid(
            "positive finite bounds and refresh interval below 30 seconds required".into(),
        ));
    }
    let registration = controller.register(&session)?;
    let (sender, receiver) = watch::channel(None);
    let cancel = cancel.child_token();
    Ok((
        Publisher {
            sender,
            max_bytes: config.max_frame_bytes,
            cancel: cancel.clone(),
        },
        Worker {
            engine,
            transport,
            session,
            config,
            registration,
            receiver,
            cancel,
            event: None,
            begin_conversation: false,
            clock: Clock::new(),
        },
    ))
}

/// Create a draft bound to the runtime claim and its cancellation. Use a
/// session allocated by [`Session::for_event`] for this same occurrence.
pub fn channel_for_event(
    engine: Engine,
    transport: Arc<dyn DraftTransport>,
    controller: Arc<Controller>,
    session: Session,
    config: Config,
    context: &crate::runtime::Context,
) -> Result<(Publisher, Worker), Error> {
    if context.envelope.scope != session.scope {
        return Err(Error::Invalid(
            "draft and runtime event scopes differ".into(),
        ));
    }
    let (publisher, mut worker) = channel(
        engine,
        transport,
        controller,
        session,
        config,
        &context.cancel,
    )?;
    worker.event = Some(EventBinding {
        id: context.envelope.id.clone(),
        fence: context.fence,
    });
    Ok((publisher, worker))
}

pub(crate) fn authorize(
    scope: &Scope,
    inbox: InboxView<'_>,
    generation: u64,
    id: NonZeroI64,
    event_fence: Option<EventFence>,
) -> Result<(), StoreError> {
    let stopped = if let Some(fence) = event_fence {
        let attempt = inbox
            .queue
            .front()
            .filter(|entry| entry.sequence == fence.sequence && &entry.envelope.scope == scope)
            .and_then(|entry| entry.draft)
            .filter(|attempt| attempt.id == id)
            .ok_or_else(|| {
                StoreError::Invalid("draft ID does not match the current inbox event".into())
            })?;
        if attempt.generation != generation {
            return Err(StoreError::Conflict);
        }
        attempt.stopped
    } else {
        inbox.draft_stopped(scope, id)
    };
    if stopped {
        Err(StoreError::GenerationStopped)
    } else {
        Ok(())
    }
}

impl Worker {
    /// Commit the final message as a fresh conversation turn. The temporary
    /// preview leaves the current turn untouched; allocation and its event
    /// receipt commit together with the final send intent.
    pub fn for_conversation(mut self) -> Self {
        self.begin_conversation = true;
        self
    }

    pub async fn run(mut self) -> Result<Report, Error> {
        if self.cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let staged = {
            let latest = self.receiver.borrow();
            let final_frame = latest.as_ref().and_then(Frame::take_final);
            if final_frame.is_none() && self.receiver.is_closed() {
                return Err(Error::Incomplete);
            }
            final_frame
        };
        let (final_revision, screen, previews_sent) = if let Some((revision, screen)) = staged {
            (revision, screen, 0)
        } else {
            let mut receiver = self.receiver.clone();
            // This read authorizes previews only. The final screen always
            // needs its own checked snapshot, even if no preview began.
            let preview = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(Error::Cancelled),
                ready = wait_for_final(&mut receiver) => {
                    ready?;
                    None
                },
                checked = self.check(None) => Some(checked?),
            };
            if let Some(checked) = preview {
                // The monitor and frames share this expiry within the same task.
                let expiry = checked.expires_at_ms.map(AtomicU64::new);
                // Read durable Stop state without waiting for its FIFO handler.
                let monitor = self.monitor(checked, expiry.as_ref());
                let frames = self.frames(receiver, expiry.as_ref());
                tokio::pin!(monitor, frames);
                tokio::select! {
                    biased;
                    _ = self.cancel.cancelled() => return Err(Error::Cancelled),
                    result = &mut monitor => return Err(result),
                    result = &mut frames => result?,
                }
            } else {
                let (revision, screen) = receiver
                    .borrow()
                    .as_ref()
                    .and_then(Frame::take_final)
                    .expect("accepted final frame cannot be superseded");
                (revision, screen, 0)
            }
        };
        let snapshot = self
            .read_state(self.engine.repository().load_snapshot(&self.session.scope))
            .await?;
        self.check_record(snapshot.view())?;
        let mut transition = Transition {
            rendering: self
                .begin_conversation
                .then_some(crate::rendering::Request::BeginConversation),
            draft_id: Some(self.session.id),
            ..Transition::default()
        };
        if self.cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if let Some(event) = self.event.take() {
            transition.event_id = Some(event.id);
            transition.event_fence = Some(event.fence);
        }
        // The engine checks Stop atomically with committing the final intent.
        // After that commit, finishing/recovering its send wins over later stops.
        let state = self
            .engine
            .transition_draft_frame(
                snapshot,
                transition,
                screen,
                self.session.generation,
                &self.cancel,
            )
            .await
            .map_err(|error| match error {
                EngineError::Cancelled => Error::Cancelled,
                error => error.into(),
            })?;
        Ok(Report {
            final_revision,
            generation: state.generation,
            previews_sent,
        })
    }

    fn can_poll_preview(&self, expiry: Option<&AtomicU64>) -> bool {
        !self.cancel.is_cancelled()
            && expiry.is_none_or(|expiry| self.clock.now() < expiry.load(Ordering::Relaxed))
    }

    fn io_deadline(&self, started_at: Instant) -> Result<Instant, Error> {
        started_at
            .checked_add(self.config.io_timeout)
            .ok_or_else(|| Error::Invalid("draft IO deadline exceeds timer range".into()))
    }

    async fn read_state<T>(
        &self,
        work: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, Error> {
        let budget = StorageBudget::until(
            self.io_deadline(Instant::now())?,
            "draft state check timed out",
        );
        budget
            .read_cancellable(work, &self.cancel, || Error::Cancelled)
            .await
    }

    async fn check(&self, previous: Option<CheckedDraft>) -> Result<CheckedDraft, Error> {
        let refreshed = self
            .read_state(self.engine.repository().read_projected(
                &self.session.scope,
                previous.map(|checked| checked.version),
                |record| {
                    let version = record.map(|record| record.version);
                    let expires_at_ms = match record {
                        Some(record) => self.check_record(record),
                        None => self.check_record(Record::default().view()),
                    }?;
                    Ok(CheckedDraft {
                        version,
                        expires_at_ms,
                    })
                },
            ))
            .await?;
        if let Some(result) = refreshed {
            return result;
        }
        let previous = previous.expect("only a conditional read can be unchanged");
        if previous
            .expires_at_ms
            .is_some_and(|expires| self.clock.now() >= expires)
        {
            return Err(StoreError::LeaseLost.into());
        }
        Ok(previous)
    }

    fn check_record(&self, record: RecordView<'_>) -> Result<Option<u64>, Error> {
        let expires = if let Some(event) = &self.event {
            let lease =
                record
                    .inbox
                    .authorize_commit(event.fence, Some(&event.id), self.clock.now())?;
            if record.state.applied_events.contains(&event.id) {
                return Err(Error::IntentCommitted);
            }
            Some(lease.expires_at_ms)
        } else {
            None
        };
        if record.state.generation != self.session.generation {
            return Err(EngineError::Stale {
                expected: self.session.generation,
                actual: record.state.generation,
            }
            .into());
        }
        authorize(
            &self.session.scope,
            record.inbox,
            record.state.generation,
            self.session.id,
            self.event.as_ref().map(|event| event.fence),
        )?;
        if !record.state.pending.is_empty() || record.state.needs_reconcile {
            return Err(Error::Invalid(
                "recover pending rendering before starting a live draft".into(),
            ));
        }
        Ok(expires)
    }

    async fn monitor(&self, mut checked: CheckedDraft, expiry: Option<&AtomicU64>) -> Error {
        loop {
            if let Some(expires_at_ms) = checked.expires_at_ms {
                let Some(deadline) = self.clock.instant_at_ms(expires_at_ms) else {
                    return StoreError::Invalid("inbox lease exceeds timer range".into()).into();
                };
                // Check at the last known expiry even when the configured
                // Stop poll is later. A confirmed renewal can extend it.
                let until = Instant::now()
                    .checked_add(self.config.check_interval)
                    .map_or(deadline, |check| check.min(deadline));
                sleep_until(until).await;
            } else {
                sleep_full(self.config.check_interval).await;
            }
            match self.check(Some(checked)).await {
                Ok(current) => {
                    checked = current;
                    if let Some((expiry, expires)) = expiry.zip(current.expires_at_ms) {
                        expiry.store(expires, Ordering::Relaxed);
                    }
                }
                Err(error) => return error,
            }
        }
    }

    async fn frames(
        &self,
        mut receiver: watch::Receiver<Option<Frame>>,
        expiry: Option<&AtomicU64>,
    ) -> Result<(u64, BoundedFrame, u64), Error> {
        let controller = &self.registration.controller;
        // Check for replacements while the other receiver waits asynchronously
        // for a final frame or publisher abandonment.
        let latest = receiver.clone();
        // Only the worker takes payloads from the watch slot. Keep the
        // selected preview by value for refreshes of the same revision.
        let mut selected: Option<(u64, Preview)> = None;
        let mut last: Option<(u64, Instant)> = None;
        let mut next = Instant::now();
        let mut quota_wait: Option<Deadline> = None;
        let mut previews = 0u64;
        let mut failures = 0u32;
        loop {
            if self.cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let closed = receiver.is_closed();
            let revision = {
                let latest = receiver.borrow_and_update();
                if let Some((revision, screen)) = latest.as_ref().and_then(Frame::take_final) {
                    return Ok((revision, screen, previews));
                }
                if closed {
                    return Err(Error::Incomplete);
                }
                latest.as_ref().map(|frame| frame.revision)
            };
            if selected
                .as_ref()
                .is_some_and(|(id, _)| Some(*id) != revision)
            {
                selected = None;
            }
            // A fixed pacing or quota delay cannot be shortened by a newer
            // partial. Unlike refresh below, it only needs to wake for a final.
            let now = Instant::now();
            let delay = quota_wait
                .map_or(Duration::ZERO, |at| {
                    at.remaining(self.clock.now_nanos_at(now))
                })
                .max(next.saturating_duration_since(now));
            if !delay.is_zero() {
                tokio::select! {
                    biased;
                    final_ready = wait_for_final(&mut receiver) => final_ready?,
                    _ = crate::time::sleep_after(now, delay.min(crate::time::MAX_SLEEP)) => {},
                }
                continue;
            }
            quota_wait = None;
            let refresh = last
                .filter(|(last_revision, _)| revision == Some(*last_revision))
                .map(|(_, started_at)| started_at + self.config.refresh_interval);
            if revision.is_none() || refresh.is_some_and(|at| at > now) {
                tokio::select! {
                    changed = receiver.changed() => changed.map_err(|_| Error::Incomplete)?,
                    _ = sleep_until(refresh.unwrap_or(now)), if refresh.is_some() => {},
                }
                continue;
            }
            // Wait for peer capacity before reading shared cooldown or
            // preparing a request. New partials are coalesced while waiting.
            let admission = async {
                while let Some(wait) = self.registration.blocked() {
                    wait.wait().await;
                }
                loop {
                    // Wait for renewal before reading cooldown. If authority
                    // expires during that read, repeat it after renewal.
                    poll_fn(|_| {
                        if self.can_poll_preview(expiry) {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                    .await;
                    controller
                        .rate
                        .wait(self.session.scope.bot, &self.cancel)
                        .await?;
                    if self.can_poll_preview(expiry) {
                        return Ok::<(), Error>(());
                    }
                }
            };
            tokio::select! {
                biased;
                final_ready = wait_for_final(&mut receiver) => {
                    final_ready?;
                    continue;
                }
                ready = admission => ready?,
            }
            let (revision, replacement) = {
                let latest = receiver.borrow();
                let frame = latest.as_ref().expect("checked above");
                if frame.final_update {
                    continue;
                }
                if receiver.is_closed() {
                    return Err(Error::Incomplete);
                }
                let replacement = if selected
                    .as_ref()
                    .is_some_and(|(id, _)| *id == frame.revision)
                {
                    None
                } else {
                    let Some(Content::Preview(preview)) = frame.take_content() else {
                        unreachable!("new revision has an unconsumed preview");
                    };
                    Some(preview)
                };
                (frame.revision, replacement)
            };
            if let Some(preview) = replacement {
                // Drop the superseded payload without holding the watch lock.
                selected = Some((revision, preview));
                failures = 0;
            }
            if !self.can_poll_preview(expiry) {
                continue;
            }
            let (_, preview) = selected.as_ref().expect("selected preview");
            let prepared = match preview {
                Preview::Text(text) => self.transport.prepare(&self.session, text),
                Preview::Rich(rich) => self.transport.prepare_rich(&self.session, rich),
            };
            if self.cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let attempt = match prepared {
                Ok(attempt) => attempt,
                Err(error) => {
                    // A rejected preview cannot terminate a draft that
                    // has advanced, nor override publisher abandonment.
                    if preview_superseded(&receiver, revision)? {
                        tokio::task::consume_budget().await;
                        continue;
                    }
                    return Err(error.into());
                }
            };
            let (started_at, result) = {
                let started = AtomicBool::new(false);
                let attempt = async {
                    // A watch check can yield before observing a staged
                    // final. Do not dispatch on the same exhausted budget.
                    tokio::task::consume_budget().await;
                    if !self.can_poll_preview(expiry) {
                        // No request started; recheck cooldown after renewal.
                        return Ok(None);
                    }
                    // Another topic may have taken the last slot while we
                    // were checking cooldown or preparing the preview.
                    let Some(mut reservation) = self.registration.reserve() else {
                        return Ok(None);
                    };
                    let started_at = reservation.call.at;
                    let deadline = self.io_deadline(started_at)?;
                    let mut attempt = attempt;
                    let result = before_deadline(
                        deadline,
                        poll_fn(|cx| {
                            // Suspend the adapter, not the timeout, while a
                            // durable read rechecks an expired inbox lease.
                            if !self.can_poll_preview(expiry) {
                                return if reservation.polled {
                                    Poll::Pending
                                } else {
                                    Poll::Ready(Ok(None))
                                };
                            }
                            if !reservation.polled {
                                match preview_superseded(&latest, revision) {
                                    Ok(false) => {}
                                    Ok(true) => return Poll::Ready(Ok(None)),
                                    Err(error) => return Poll::Ready(Err(error)),
                                }
                                reservation.polled = true;
                                started.store(true, Ordering::Relaxed);
                            }
                            attempt.as_mut().poll(cx).map(|result| Ok(Some(result)))
                        }),
                    )
                    .await;
                    let result = match result.transpose()? {
                        Some(Some(result)) => result,
                        Some(None) => return Ok(None),
                        None if reservation.polled => {
                            Err(TransportError::Uncertain("draft request timed out".into()))
                        }
                        None => Err(TransportError::Retryable(
                            "draft request timed out before dispatch".into(),
                        )),
                    };
                    // QuotaWait is proof of local non-dispatch. A timeout
                    // after polling, a remote rejection or cancellation is not.
                    if matches!(result, Err(TransportError::QuotaWait(_))) {
                        reservation.polled = false;
                    }
                    Ok::<_, Error>(Some((started_at, result)))
                };
                tokio::pin!(attempt);
                let result = tokio::select! {
                    biased;
                    final_ready = wait_for_final(&mut receiver) => {
                        // Abandonment needs no preview acknowledgement. When a final
                        // screen is staged, let the in-flight attempt settle first.
                        final_ready?;
                        if !started.load(Ordering::Relaxed) {
                            continue;
                        }
                        attempt.await
                    }
                    result = &mut attempt => result,
                }?;
                let Some(settled) = result else {
                    continue;
                };
                settled
            };
            next = next.max(Instant::now() + self.config.min_interval);
            match result {
                Ok(()) => {
                    previews = previews.saturating_add(1);
                    failures = 0;
                    // Telegram may have applied the preview before the reply arrived.
                    last = Some((revision, started_at));
                }
                Err(error) => {
                    match &error {
                        TransportError::FloodWait(retry_at) => {
                            // A server cooldown is shared, even for an obsolete revision.
                            controller.rate.restore(self.session.scope.bot, *retry_at);
                            controller
                                .rate
                                .publish(self.session.scope.bot, &self.cancel)
                                .await?;
                        }
                        TransportError::QuotaWait(retry_at) => {
                            // Local admission delays pace this draft, without blocking other
                            // bot calls or preventing the final frame from taking precedence.
                            quota_wait = Some(*retry_at);
                        }
                        _ => {}
                    }
                    if preview_superseded(&receiver, revision)? {
                        continue;
                    }
                    failures = failures.saturating_add(1);
                    if failures >= self.config.max_attempts
                        || !matches!(
                            error,
                            TransportError::FloodWait(_)
                                | TransportError::QuotaWait(_)
                                | TransportError::Retryable(_)
                                | TransportError::Uncertain(_)
                        )
                    {
                        return Err(error.into());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{model::UserId, simulation::SimulatedTransport, store::MemoryStore};

    #[test]
    fn draft_publishers_enforce_exact_binary_frame_boundaries() {
        fn assert_bound<T: Serialize + Clone>(
            value: T,
            publish: impl Fn(&Publisher, u64, T) -> Result<(), Error>,
        ) {
            let mut reference = Vec::new();
            let size = crate::codec::binary::append(&value, &mut reference, usize::MAX).unwrap();
            let (sender, mut receiver) = watch::channel(None);
            let mut publisher = Publisher {
                sender,
                max_bytes: size - 1,
                cancel: CancellationToken::new(),
            };
            assert!(matches!(
                publish(&publisher, 1, value.clone()),
                Err(Error::Invalid(_))
            ));
            assert!(receiver.borrow_and_update().is_none());
            publisher.max_bytes = size;
            publish(&publisher, 1, value).unwrap();
            assert_eq!(receiver.borrow().as_ref().unwrap().revision, 1);
        }

        let quoted = "\"\\é".repeat(256);
        assert_bound(Text::plain(&quoted), Publisher::update);
        assert_bound(
            crate::rich::RichMessage::html(format!("<pre>{quoted}</pre>")),
            Publisher::update_rich,
        );
        assert_bound(Screen::text("final", quoted), Publisher::finish);
    }

    #[tokio::test(start_paused = true)]
    async fn refund_wakes_peer_topics_without_losing_other_attempts_at_the_same_instant() {
        let scope = Scope::private(BotId(1), UserId(11));
        let mut topic = scope.clone();
        if let Target::Chat { thread, .. } = &mut topic.target {
            *thread = Some(MessageId(1));
        }
        let controller = Arc::new(Controller::new(Arc::new(RateController::default()), 2).unwrap());
        let a = controller.register(&Session::new(scope, 0)).unwrap();
        let b = controller.register(&Session::new(topic, 0)).unwrap();
        let start = Instant::now();
        for _ in 0..18 {
            a.reserve().unwrap().polled = true;
        }
        let unpolled_a = a.reserve().unwrap();
        let unpolled_b = b.reserve().unwrap();
        assert!(
            b.reserve().is_none(),
            "pending calls must exhaust the window"
        );
        let wait = b.blocked().unwrap();
        drop(unpolled_a);
        // The refund happened before this waiter was ever polled.
        wait.wait().await;
        assert_eq!(Instant::now(), start);
        drop(unpolled_b);
        b.reserve().unwrap().polled = true;
        b.reserve().unwrap().polled = true;
        assert!(a.reserve().is_none(), "dispatches must remain charged");
        let short_wait = a.blocked().unwrap();
        short_wait.wait().await;
        let short = start + SHORT_WINDOW;
        assert!((short..short + Duration::from_millis(2)).contains(&Instant::now()));
        for _ in 0..20 {
            b.reserve().unwrap().polled = true;
        }
        assert!(
            a.reserve().is_none(),
            "forty calls must exhaust the long window"
        );
        let long_wait = a.blocked().unwrap();
        long_wait.wait().await;
        let long = start + LONG_WINDOW;
        assert!((long..long + Duration::from_millis(2)).contains(&Instant::now()));
        assert!(a.reserve().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn saturated_chat_defers_preparation_but_does_not_block_another_chat() {
        struct Prepare(tokio::sync::mpsc::UnboundedSender<String>);

        impl DraftTransport for Prepare {
            fn validate_session(&self, _: &Session) -> Result<(), TransportError> {
                Ok(())
            }

            fn prepare<'a>(
                &'a self,
                _: &'a Session,
                text: &'a Text,
            ) -> Result<BoxFuture<'a, Result<(), TransportError>>, TransportError> {
                self.0.send(text.plain.clone()).unwrap();
                if text.plain == "obsolete" {
                    return Err(TransportError::Invalid(
                        "obsolete preview cannot be prepared".into(),
                    ));
                }
                Ok(Box::pin(async { Ok(()) }))
            }
        }

        let engine = Engine::new(
            Arc::new(MemoryStore::default()),
            Arc::new(SimulatedTransport::default()),
        );
        let (send, mut prepared) = tokio::sync::mpsc::unbounded_channel();
        let adapter = Arc::new(Prepare(send));
        let controller = Arc::new(Controller::new(Arc::new(RateController::default()), 2).unwrap());
        let cancel = CancellationToken::new();
        let bot = BotId(1);
        let mut topic = Scope::private(bot, UserId(11));
        let filler = controller
            .register(&Session::new(topic.clone(), 0))
            .unwrap();
        for _ in 0..20 {
            filler.reserve().unwrap().polled = true;
        }
        drop(filler); // The idle chat must retain its quota history.
        if let Target::Chat { thread, .. } = &mut topic.target {
            *thread = Some(MessageId(1));
        }
        let open = |scope| {
            channel(
                engine.clone(),
                adapter.clone(),
                controller.clone(),
                Session::new(scope, 0),
                Config::default(),
                &cancel,
            )
            .unwrap()
        };
        let (busy, busy_worker) = open(topic);
        let (free, free_worker) = open(Scope::private(bot, UserId(12)));
        busy.update(1, Text::plain("obsolete")).unwrap();
        free.update(1, Text::plain("other chat")).unwrap();
        let start = Instant::now();
        let produce = async {
            assert_eq!(prepared.recv().await.unwrap(), "other chat");
            assert_eq!(Instant::now(), start);
            free.finish(2, Screen::text("final", "free chat")).unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
            busy.update(2, Text::plain("latest")).unwrap();
            assert_eq!(prepared.recv().await.unwrap(), "latest");
            assert!(Instant::now() >= start + SHORT_WINDOW);
            busy.finish(3, Screen::text("final", "initially busy chat"))
                .unwrap();
        };
        let (busy_report, free_report, ()) = tokio::time::timeout(Duration::from_secs(7), async {
            tokio::join!(busy_worker.run(), free_worker.run(), produce)
        })
        .await
        .unwrap();
        assert_eq!(busy_report.unwrap().previews_sent, 1);
        assert_eq!(free_report.unwrap().previews_sent, 1);

        let third = Session::new(Scope::private(bot, UserId(13)), 0);
        assert!(matches!(controller.register(&third), Err(Error::Capacity)));
        sleep_until(start + LONG_WINDOW).await;
        assert!(controller.register(&third).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_preview_superseded_in_preparation_does_not_consume_the_last_slot() {
        #[derive(Default)]
        struct Replace(Mutex<Option<Publisher>>);
        impl DraftTransport for Replace {
            fn validate_session(&self, _: &Session) -> Result<(), TransportError> {
                Ok(())
            }

            fn prepare<'a>(
                &'a self,
                _: &'a Session,
                text: &'a Text,
            ) -> Result<BoxFuture<'a, Result<(), TransportError>>, TransportError> {
                let mut publisher = self.0.lock().unwrap();
                if text.plain == "old" {
                    publisher
                        .as_ref()
                        .unwrap()
                        .update(2, Text::plain("new"))
                        .unwrap();
                    Ok(Box::pin(async {
                        panic!("the superseded draft reached the adapter")
                    }))
                } else {
                    let publisher = publisher.take().unwrap();
                    Ok(Box::pin(async move {
                        publisher.finish(3, Screen::text("final", "kept")).unwrap();
                        Ok(())
                    }))
                }
            }
        }

        let engine = Engine::new(
            Arc::new(MemoryStore::default()),
            Arc::new(SimulatedTransport::default()),
        );
        let adapter = Arc::new(Replace::default());
        let controller = Arc::new(Controller::new(Arc::new(RateController::default()), 1).unwrap());
        let (publisher, worker) = channel(
            engine,
            adapter.clone(),
            controller,
            Session::new(Scope::private(BotId(1), UserId(11)), 0),
            Config::default(),
            &CancellationToken::new(),
        )
        .unwrap();
        for _ in 0..19 {
            worker.registration.reserve().unwrap().polled = true;
        }
        publisher.update(1, Text::plain("old")).unwrap();
        *adapter.0.lock().unwrap() = Some(publisher);
        let report = tokio::time::timeout(Duration::from_secs(1), worker.run())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.final_revision, 3);
        assert_eq!(report.previews_sent, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn local_quota_wait_paces_retries_without_deferring_the_bot_or_final() {
        const WAIT: Duration = Duration::from_secs(3);
        struct Throttled {
            attempts: tokio::sync::mpsc::UnboundedSender<(String, Instant)>,
            first: AtomicBool,
            clock: Clock,
        }
        impl DraftTransport for Throttled {
            fn validate_session(&self, _: &Session) -> Result<(), TransportError> {
                Ok(())
            }

            fn prepare<'a>(
                &'a self,
                _: &'a Session,
                text: &'a Text,
            ) -> Result<BoxFuture<'a, Result<(), TransportError>>, TransportError> {
                Ok(Box::pin(async move {
                    self.attempts
                        .send((text.plain.clone(), Instant::now()))
                        .unwrap();
                    if !self.first.swap(true, Ordering::Relaxed) {
                        let retry_at = Deadline::from_millis(self.clock.deadline_after_wide(WAIT));
                        tokio::time::sleep(Duration::from_millis(750)).await;
                        Err(TransportError::QuotaWait(retry_at))
                    } else if text.plain == "long" {
                        Err(TransportError::QuotaWait(Deadline::from_millis(u128::MAX)))
                    } else {
                        Ok(())
                    }
                }))
            }
        }

        let (attempts, mut observed) = tokio::sync::mpsc::unbounded_channel();
        let clock = Clock::new();
        let adapter = Arc::new(Throttled {
            attempts,
            first: AtomicBool::new(false),
            clock: clock.clone(),
        });
        let engine = Engine::new(
            Arc::new(MemoryStore::default()),
            Arc::new(SimulatedTransport::default()),
        );
        let rate = Arc::new(RateController::default());
        let controller = Arc::new(Controller::new(rate.clone(), 1).unwrap());
        let bot = BotId(1);
        let session = Session::new(Scope::private(bot, UserId(11)), 0);
        let cancel = CancellationToken::new();
        let (publisher, mut worker) = channel(
            engine,
            adapter,
            controller,
            session,
            Config::default(),
            &cancel,
        )
        .unwrap();
        worker.clock = clock;
        // Fill all but one shared slot. The quota denial must return the last
        // slot rather than leaving the newer preview blocked for five seconds.
        for _ in 0..19 {
            worker.registration.reserve().unwrap().polled = true;
        }
        publisher.update(1, Text::plain("first")).unwrap();
        let worker = tokio::spawn(worker.run());
        tokio::time::timeout(Duration::from_secs(10), async {
            let (first, started) = observed.recv().await.unwrap();
            assert_eq!(first, "first");
            rate.wait(bot, &cancel).await.unwrap();
            assert_eq!(Instant::now(), started, "local quota is not bot-wide");
            publisher.update(2, Text::plain("newer")).unwrap();
            let (newer, retried) = observed.recv().await.unwrap();
            assert_eq!(newer, "newer");
            assert!(retried >= started + WAIT);
            assert!(retried < started + WAIT + Duration::from_millis(20));
            publisher.update(3, Text::plain("long")).unwrap();
            assert_eq!(observed.recv().await.unwrap().0, "long");
            tokio::time::advance(Duration::from_secs(1)).await;
            assert!(matches!(
                observed.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ));
            publisher.finish(4, Screen::text("final", "kept")).unwrap();
            let report = worker.await.unwrap().unwrap();
            assert_eq!(report.final_revision, 4);
            assert_eq!(report.previews_sent, 1);
        })
        .await
        .expect("local quota delays must not block finalization");
    }

    #[cfg(feature = "bot-api")]
    #[tokio::test]
    async fn obsolete_http_preview_failure_does_not_discard_the_new_revision() {
        use crate::{bot_api, rich::RichMessage, text::EntityKind};
        use tokio::{
            io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
            net::{TcpListener, TcpStream},
        };

        async fn preview(listener: &TcpListener, method: &str) -> (TcpStream, serde_json::Value) {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let path = line.split_ascii_whitespace().nth(1).unwrap();
            assert_eq!(path.rsplit('/').next(), Some(method));
            let mut length = None;
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                if name.eq_ignore_ascii_case("content-length") {
                    length = Some(value.trim().parse::<usize>().unwrap());
                }
            }
            let mut body = vec![0; length.unwrap()];
            reader.read_exact(&mut body).await.unwrap();
            (reader.into_inner(), serde_json::from_slice(&body).unwrap())
        }

        async fn reply(mut stream: TcpStream, status: &str, body: &str) {
            let headers = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            stream.write_all(body.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let adapter = Arc::new(bot_api::Client::new("1:offline".into(), bot_api::Config {
                api_base: format!("http://{}", listener.local_addr().unwrap()),
                ..Default::default()
            }).unwrap());
            let rejected = adapter.request_result::<bool>(
                "sendMessageDraft",
                &serde_json::json!({"chat_id": 11, "draft_id": 0}),
                Vec::new(),
            ).await;
            assert!(matches!(rejected, Err(bot_api::ApiError::Invalid(reason)) if reason.contains("draft_id")));
            let simulator = Arc::new(SimulatedTransport::default());
            let engine = Engine::new(Arc::new(MemoryStore::default()), simulator.clone());
            let controller = Arc::new(Controller::new(Arc::new(RateController::default()), 1).unwrap());
            let mut scope = Scope::private(BotId(1), UserId(11));
            if let Target::Chat { thread, .. } = &mut scope.target {
                *thread = Some(MessageId(7));
            }
            let session = Session::new(scope.clone(), 0);
            let draft_id = session.id.get();
            let (publisher, worker) = channel(engine, adapter, controller, session, Config {
                min_interval: Duration::from_millis(1),
                max_attempts: 2,
                ..Default::default()
            }, &CancellationToken::new()).unwrap();

            let mut text = Text::default();
            text.push("😀", Some(EntityKind::CustomEmoji { document_id: i64::MIN }));
            text.push("Alice", Some(EntityKind::Mention { user: UserId(12) }));
            publisher.update(1, text).unwrap();
            let worker = tokio::spawn(worker.run());
            let temporary = r#"{"ok":false,"error_code":500,"description":"temporary"}"#;
            let (first, body) = preview(&listener, "sendMessageDraft").await;
            assert_eq!(body, serde_json::json!({
                "chat_id": 11, "message_thread_id": 7, "draft_id": draft_id,
                "can_stop": true, "keep_on_stop": false, "text": "😀Alice",
                "entities": [
                    {"type": "custom_emoji", "offset": 0, "length": 2, "custom_emoji_id": i64::MIN.to_string()},
                    {"type": "text_mention", "offset": 2, "length": 5, "user": {"id": 12}}
                ]
            }));
            reply(first, "500 Internal Server Error", temporary).await;
            let (old, _) = preview(&listener, "sendMessageDraft").await;
            publisher.update_rich(2, RichMessage::html("<b>new</b>")).unwrap();
            reply(old, "400 Bad Request", r#"{"ok":false,"error_code":400,"description":"obsolete"}"#).await;
            let (new, body) = preview(&listener, "sendRichMessageDraft").await;
            assert_eq!(body, serde_json::json!({
                "chat_id": 11, "message_thread_id": 7, "draft_id": draft_id,
                "can_stop": true, "keep_on_stop": false,
                "rich_message": {"html": "<b>new</b>", "is_rtl": false, "skip_entity_detection": false}
            }));
            reply(new, "200 OK", r#"{"ok":true,"result":false}"#).await;
            let (retry, _) = preview(&listener, "sendRichMessageDraft").await;
            publisher.finish(3, Screen::text("final", "kept")).unwrap();
            reply(retry, "200 OK", r#"{"ok":true,"result":true}"#).await;
            let report = worker.await.unwrap().unwrap();
            assert_eq!(report.final_revision, 3);
            assert_eq!(report.previews_sent, 1);
            assert_eq!(simulator.messages(&scope).unwrap().len(), 1);
        }).await.expect("draft must recover and finalize");
    }

    #[cfg(all(feature = "bot-api", feature = "redb"))]
    #[tokio::test(start_paused = true)]
    async fn durable_preview_poll_observes_the_first_insert_and_cached_lease_expiry() {
        use crate::{
            bot_api,
            event::{Envelope, Event},
            inbox::{Admission, Inbox},
            runtime::Context,
            store::RedbStore,
        };
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::open(dir.path().join("drafts.redb")).unwrap());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let engine = Engine::new(store, Arc::new(SimulatedTransport::default()));
        // Authorization does not dispatch a preview. Use the real adapter
        // without polling a network request.
        let adapter =
            Arc::new(bot_api::Client::new("1:offline".into(), Default::default()).unwrap());
        let controller = Arc::new(Controller::new(Arc::new(RateController::default()), 2).unwrap());
        let cancel = CancellationToken::new();
        let envelope = |scope: &Scope, event| Envelope {
            id: EventId("draft-fixture".into()),
            scope: scope.clone(),
            actor: scope.owner,
            actor_language_code: None,
            received_at_ms: 0,
            event,
            message_metadata: None,
            raw: None,
        };
        let scope = Scope::private(BotId(1), UserId(11));
        let session = Session::new(scope.clone(), 0);
        let stop = Event::GenerationStopped {
            draft_id: session.id.get(),
        };
        let (_sender, standalone) = channel(
            engine.clone(),
            adapter.clone(),
            controller.clone(),
            session,
            Config::default(),
            &cancel,
        )
        .unwrap();
        let absent = standalone.check(None).await.unwrap();
        assert_eq!(absent.version, None);
        assert_eq!(standalone.check(Some(absent)).await.unwrap().version, None);
        assert_eq!(
            inbox.ingest(envelope(&scope, stop)).await.unwrap(),
            Admission::Accepted
        );
        assert_eq!(
            inbox
                .repository()
                .backend()
                .load_control(&scope)
                .await
                .unwrap()
                .unwrap()
                .version,
            0
        );
        assert!(matches!(
            standalone.check(Some(absent)).await,
            Err(Error::Store(StoreError::GenerationStopped))
        ));

        for (user, commit_intent) in [(12, false), (13, true)] {
            let scope = Scope::private(BotId(1), UserId(user));
            inbox
                .ingest(envelope(
                    &scope,
                    Event::Internal {
                        name: "generate".into(),
                        payload: Arc::new(serde_json::Value::Null),
                    },
                ))
                .await
                .unwrap();
            let claim = inbox
                .claim(&scope, Duration::from_secs(5))
                .await
                .unwrap()
                .unwrap();
            let context = Context::from_claim(claim.clone(), cancel.clone());
            let session = Session::for_event(&engine, &context).await.unwrap();
            let (_sender, bound) = channel_for_event(
                engine.clone(),
                adapter.clone(),
                controller.clone(),
                session,
                Config::default(),
                &context,
            )
            .unwrap();
            let checked = bound.check(None).await.unwrap();
            assert_eq!(
                bound.check(Some(checked)).await.unwrap().expires_at_ms,
                checked.expires_at_ms
            );
            inbox.renew(&claim, Duration::from_secs(10)).await.unwrap();
            let renewed = bound.check(Some(checked)).await.unwrap();
            assert!(renewed.expires_at_ms.unwrap() > checked.expires_at_ms.unwrap());
            assert_ne!(renewed.version, checked.version);
            if commit_intent {
                let store = inbox.repository().backend();
                let mut next = store.load_state(&scope).await.unwrap().unwrap();
                let expected = next.control;
                // A journal update may leave the logical state revision and
                // generation unchanged. It must still invalidate the poll.
                next.state
                    .applied_events
                    .push_back(context.envelope.id.clone());
                next.control.version += 1;
                assert!(
                    store
                        .compare_exchange_state(&scope, expected, &next, None, None)
                        .await
                        .unwrap()
                );
                assert!(matches!(
                    bound.check(Some(renewed)).await,
                    Err(Error::IntentCommitted)
                ));
            } else {
                tokio::time::advance(Duration::from_secs(11)).await;
                assert!(matches!(
                    bound.check(Some(renewed)).await,
                    Err(Error::Store(StoreError::LeaseLost))
                ));
            }
        }
    }
}
