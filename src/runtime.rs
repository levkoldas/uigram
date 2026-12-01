//! Bounded per-scope FIFO dispatch with durable admission and supervised tasks.
use std::{
    collections::{BTreeMap, VecDeque, btree_map::Entry},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

mod health;
#[cfg(any(feature = "bot-api", feature = "telegram"))]
pub(crate) mod scope;
use health::{Counters, increment};
pub use health::{Health, StorageStatus};

use async_trait::async_trait;
use futures_util::FutureExt;
use thiserror::Error;
use tokio::{
    sync::{Notify, Semaphore},
    task::{Id, JoinError, JoinSet},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use crate::{
    callback_query::{Acknowledger, Answer, EvidenceError, data_callback},
    event::{Envelope, EventKind, Priority},
    inbox::{
        Admission, Claim, ClaimOutcome, DiscoveryCursor, DiscoveryPage, FollowUp, Inbox,
        RetrySchedule, ScopeWork,
    },
    model::{BotId, Scope},
    store::{StorageBudget, StoreError, scope_fingerprint},
    time::{before_deadline, sleep_until},
    transport::TransportError,
};

#[derive(Debug, Clone, Error)]
pub enum HandlerError {
    #[error("retryable handler failure: {message}")]
    Retry {
        message: String,
        schedule: RetrySchedule,
    },
    #[error("handler rejected event: {0}")]
    Rejected(String),
    #[error("handler deadline exceeded")]
    Timeout,
    #[error("handler panicked")]
    Panic,
}

pub struct Context {
    pub envelope: Arc<Envelope>,
    pub attempt: u32,
    pub cancel: CancellationToken,
    pub fence: crate::inbox::EventFence,
    pub(crate) job_id: Option<crate::scheduler::JobId>,
    pub(crate) stream_frame: Option<crate::streaming::Checkpoint>,
}

impl Context {
    /// Construct a handler context for an explicitly claimed inbox occurrence.
    pub fn from_claim(claim: Claim, cancel: CancellationToken) -> Self {
        let fence = claim.fence();
        Self {
            envelope: claim.entry.envelope,
            attempt: claim.attempt,
            cancel,
            fence,
            job_id: claim.entry.job.map(|job| job.id),
            stream_frame: claim.entry.stream_frame,
        }
    }

    /// Answer a normalized data callback without journaling it or changing application
    /// state. Game callbacks use the separate game launch transport.
    pub async fn acknowledge_callback(
        &self,
        transport: &dyn Acknowledger,
        answer: Answer<'_>,
    ) -> Result<(), TransportError> {
        let callback = data_callback(&self.envelope).map_err(|error| {
            TransportError::Invalid(
                match error {
                    EvidenceError::NotDataCallback => "event is not a data callback",
                    EvidenceError::InvalidContext => "invalid callback query evidence",
                }
                .into(),
            )
        })?;
        transport
            .acknowledge(
                self.envelope.scope.bot,
                callback.query_id,
                answer,
                &self.cancel,
            )
            .await
    }

    /// Attach both deduplication identity and the current runtime lease fence.
    pub fn bind(&self, mut transition: crate::engine::Transition) -> crate::engine::Transition {
        transition.event_id = Some(self.envelope.id.clone());
        transition.event_fence = Some(self.fence);
        transition
    }

    /// Attach deduplication identity, explicitly without commit authorization.
    /// Only use for inputs allowed to finish after the runtime claim expires or
    /// is superseded. Jobs, drafts and normal handlers should use `bind`.
    pub fn bind_replay_only(
        &self,
        mut transition: crate::engine::Transition,
    ) -> crate::engine::Transition {
        transition.event_id = Some(self.envelope.id.clone());
        transition.event_fence = None;
        transition
    }
}

#[async_trait]
pub trait Handler: Send + Sync + 'static {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Control {
    Continue,
    Handled,
}

#[async_trait]
pub trait Middleware: Send + Sync + 'static {
    async fn before(&self, context: &Context) -> Result<Control, HandlerError>;
    async fn after(
        &self,
        _context: &Context,
        _result: &Result<(), HandlerError>,
    ) -> Result<(), HandlerError> {
        Ok(())
    }
}

/// The first pipeline failure reaches this policy. It must not block.
pub trait ErrorPolicy: Send + Sync + 'static {
    /// None holds the event. Some chooses when to retry, unless the attempt
    /// limit is reached or the deadline cannot be persisted.
    /// An unwinding policy panic holds the event for review instead of retrying it.
    fn retry_schedule(&self, context: &Context, error: &HandlerError) -> Option<RetrySchedule>;
}

pub struct DefaultErrorPolicy;
impl ErrorPolicy for DefaultErrorPolicy {
    fn retry_schedule(&self, context: &Context, error: &HandlerError) -> Option<RetrySchedule> {
        match error {
            HandlerError::Rejected(_) => None,
            HandlerError::Retry { schedule, .. } => Some(*schedule),
            HandlerError::Timeout | HandlerError::Panic => Some(RetrySchedule::After(
                Duration::from_secs(1u64 << context.attempt.min(8)),
            )),
        }
    }
}

struct PipelineOutcome {
    result: Result<(), HandlerError>,
    panicked: bool,
}

impl PipelineOutcome {
    fn fail(&mut self, error: HandlerError) {
        self.panicked |= matches!(error, HandlerError::Panic);
        if self.result.is_ok() {
            self.result = Err(error);
        }
    }
}

async fn run_stage<T>(
    stage: impl AsyncFnOnce() -> Result<T, HandlerError>,
) -> Result<T, HandlerError> {
    AssertUnwindSafe(async move { stage().await })
        .catch_unwind()
        .await
        .unwrap_or(Err(HandlerError::Panic))
}

/// One pipeline for messages, inline queries, payments, raw and internal events.
/// Authorization belongs in a middleware before the event router.
pub struct Pipeline {
    handler: Arc<dyn Handler>,
    middleware: Vec<Arc<dyn Middleware>>,
    errors: Option<Arc<dyn ErrorPolicy>>,
}

impl Pipeline {
    pub fn new(handler: Arc<dyn Handler>) -> Self {
        Self {
            handler,
            middleware: Vec::new(),
            errors: None,
        }
    }

    pub fn with_middleware(mut self, middleware: Arc<dyn Middleware>) -> Self {
        self.middleware.push(middleware);
        self
    }

    pub fn with_error_policy(mut self, errors: Arc<dyn ErrorPolicy>) -> Self {
        self.errors = Some(errors);
        self
    }

    async fn dispatch(
        &self,
        context: &Context,
        can_enter: impl Fn() -> bool,
        outcome: &mut PipelineOutcome,
    ) {
        if let Err(error) = context.envelope.validate_scope() {
            outcome.fail(HandlerError::Rejected(error.to_string()));
            return;
        }
        let mut entered = 0;
        let mut handled = false;
        for middleware in &self.middleware {
            if !can_enter() {
                outcome.fail(HandlerError::Timeout);
                return;
            }
            entered += 1;
            match run_stage(async || middleware.before(context).await).await {
                Ok(Control::Continue) => {}
                Ok(Control::Handled) => {
                    handled = true;
                    break;
                }
                Err(error) => {
                    outcome.fail(error);
                    break;
                }
            }
        }
        if outcome.result.is_ok() && !handled {
            if !can_enter() {
                outcome.fail(HandlerError::Timeout);
                return;
            }
            if let Err(error) = run_stage(async || self.handler.handle(context).await).await {
                outcome.fail(error);
            }
        }
        for middleware in self.middleware[..entered].iter().rev() {
            if !can_enter() {
                outcome.fail(HandlerError::Timeout);
                return;
            }
            if let Err(error) =
                run_stage(async || middleware.after(context, &outcome.result).await).await
            {
                outcome.fail(error);
            }
        }
    }
}

pub struct Router {
    routes: BTreeMap<EventKind, Arc<dyn Handler>>,
    fallback: Arc<dyn Handler>,
}

impl Router {
    /// Unmatched-event behaviour is explicit, including deliberate ignoring.
    pub fn new(fallback: Arc<dyn Handler>) -> Self {
        Self {
            routes: BTreeMap::new(),
            fallback,
        }
    }
    pub fn register(
        &mut self,
        kind: EventKind,
        handler: Arc<dyn Handler>,
    ) -> Result<(), StoreError> {
        let Entry::Vacant(route) = self.routes.entry(kind) else {
            return Err(StoreError::Invalid(format!(
                "duplicate event route: {kind:?}"
            )));
        };
        route.insert(handler);
        Ok(())
    }
}

#[async_trait]
impl Handler for Router {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        self.routes
            .get(&context.envelope.event.kind())
            .unwrap_or(&self.fallback)
            .handle(context)
            .await
    }
}

/// Separate handlers/engines/credentials for each bot under one bounded runtime.
#[derive(Default)]
pub struct BotRouter {
    handlers: BTreeMap<BotId, Arc<dyn Handler>>,
}

impl BotRouter {
    pub fn register(&mut self, bot: BotId, handler: Arc<dyn Handler>) -> Result<(), StoreError> {
        if bot.0 > 0
            && let Entry::Vacant(route) = self.handlers.entry(bot)
        {
            route.insert(handler);
            Ok(())
        } else {
            Err(StoreError::Invalid("invalid or duplicate bot route".into()))
        }
    }
}

#[async_trait]
impl Handler for BotRouter {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        let handler = self
            .handlers
            .get(&context.envelope.scope.bot)
            .ok_or_else(|| HandlerError::Rejected("bot is not registered".into()))?;
        handler.handle(context).await
    }
}

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub workers: usize,
    pub ready_capacity: usize,
    pub ingress_concurrency: usize,
    pub query_burst: usize,
    pub max_attempts: u32,
    pub lease_duration: Duration,
    pub handler_timeout: Duration,
    /// How often to discover writes from other processes. Known deadlines
    /// and local change notifications can wake dispatch sooner.
    pub poll_interval: Duration,
    pub shutdown_grace: Duration,
    /// Maximum age of a successful runtime storage observation for readiness.
    pub health_max_age: Duration,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            workers: 32,
            ready_capacity: 128,
            ingress_concurrency: 16,
            query_burst: 8,
            max_attempts: 8,
            lease_duration: Duration::from_secs(30),
            handler_timeout: Duration::from_secs(60),
            poll_interval: DEFAULT_POLL_INTERVAL,
            shutdown_grace: Duration::from_secs(20),
            health_max_age: Duration::from_secs(120),
        }
    }
}

#[derive(Clone)]
pub struct Ingress {
    inbox: Inbox,
    admission: Arc<AdmissionGate>,
    counters: Arc<Counters>,
    health_max_age: Duration,
}

impl Ingress {
    /// The repository used by durable admission, for adapter cursor transactions.
    pub fn repository(&self) -> &crate::store::Repository {
        self.inbox.repository()
    }
    /// Returns only after durable admission. Do not acknowledge Telegram on Err.
    pub async fn submit(&self, envelope: Envelope) -> Result<Admission, StoreError> {
        self.submit_before(envelope, None, |_| {}).await
    }

    pub(crate) async fn submit_before(
        &self,
        envelope: Envelope,
        budget: Option<StorageBudget>,
        on_validated: impl FnOnce(&Scope) + Send,
    ) -> Result<Admission, StoreError> {
        let result = async {
            if !self.admission.is_accepting() {
                return Err(StoreError::Closed);
            }
            let permit = async {
                self.admission
                    .slots
                    .acquire()
                    .await
                    .map_err(|_| StoreError::Closed)
            };
            let _permit = if let Some(budget) = budget {
                budget.wait(permit).await?
            } else {
                permit.await?
            };
            // On cancellation, the write future drops before this admission
            // guard releases the drain barrier.
            let _admission = self.admission.enter()?;
            self.counters
                .observe(self.inbox.ingest_before(envelope, budget, on_validated))
                .await
        }
        .await;
        match &result {
            Ok(Admission::Accepted) => increment(&self.counters.admitted),
            Ok(Admission::Duplicate) => increment(&self.counters.duplicates),
            Err(_) => increment(&self.counters.admission_rejected),
        }
        result
    }

    /// A bounded snapshot for monitoring or an application-owned readiness route.
    /// It reports observed storage IO, not Telegram connectivity or a write probe.
    pub fn health(&self) -> Health {
        self.counters
            .snapshot(self.health_max_age, self.admission.is_accepting())
    }
}

// The high bit closes admission atomically with respect to entering storage.
// The low bits count only entrants holding a semaphore permit, so they cannot
// reach the high bit. A waiting acquire may reserve a permit without entering.
const ADMISSION_CLOSED: usize = 1 << (usize::BITS - 1);

struct AdmissionGate {
    slots: Semaphore,
    state: AtomicUsize,
    released: Notify,
}

impl AdmissionGate {
    fn is_accepting(&self) -> bool {
        self.state.load(Ordering::Acquire) & ADMISSION_CLOSED == 0
    }

    fn enter(&self) -> Result<AdmissionGuard<'_>, StoreError> {
        let mut state = self.state.load(Ordering::Relaxed);
        loop {
            if state & ADMISSION_CLOSED != 0 {
                return Err(StoreError::Closed);
            }
            match self.state.compare_exchange_weak(
                state,
                state + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(AdmissionGuard { gate: self }),
                Err(current) => state = current,
            }
        }
    }

    fn close(&self) {
        self.state.fetch_or(ADMISSION_CLOSED, Ordering::AcqRel);
        self.slots.close();
    }

    fn drained(&self) -> bool {
        self.state.load(Ordering::Acquire) == ADMISSION_CLOSED
    }
}

struct AdmissionGuard<'a> {
    gate: &'a AdmissionGate,
}

impl Drop for AdmissionGuard<'_> {
    fn drop(&mut self) {
        if self.gate.state.fetch_sub(1, Ordering::AcqRel) == (ADMISSION_CLOSED | 1) {
            self.gate.released.notify_one();
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ShutdownReport {
    /// Cancelled workers, excluding finished results not yet collected when
    /// grace expired. An interrupted store operation may still commit.
    pub interrupted: usize,
    /// This runtime finished its local drain and observed no immediately runnable work.
    /// Held and future work may remain. This is false if an admission or
    /// runtime-managed write lost its acknowledgement and could still commit
    /// after the scan. This is not a barrier for other writers.
    pub ready_work_drained: bool,
}

pub struct Runtime {
    inbox: Inbox,
    pipeline: Arc<Pipeline>,
    config: RuntimeConfig,
    ingress: Ingress,
}

impl Runtime {
    pub fn new(
        mut inbox: Inbox,
        pipeline: Pipeline,
        config: RuntimeConfig,
    ) -> Result<Self, StoreError> {
        // A monotonic timer can fit a duration that the durable epoch cannot.
        inbox.validate_lease_duration(config.lease_duration)?;
        let now = Instant::now();
        if config.workers == 0
            || config.ready_capacity < config.workers
            || config.ready_capacity > 1024
            || config.ingress_concurrency == 0
            || config.ingress_concurrency > Semaphore::MAX_PERMITS
            || config.query_burst == 0
            || config.max_attempts == 0
            || config.lease_duration < Duration::from_millis(30)
            || config.handler_timeout.is_zero()
            || config.poll_interval.is_zero()
            || config.health_max_age.is_zero()
            || [
                config.lease_duration,
                config.handler_timeout,
                config.poll_interval,
                config.shutdown_grace,
                config.health_max_age,
            ]
            .into_iter()
            .any(|duration| now.checked_add(duration).is_none())
        {
            return Err(StoreError::Invalid(
                "invalid runtime bounds/deadlines".into(),
            ));
        }
        inbox.monitor_write_acknowledgements();
        let ingress = Ingress {
            inbox: inbox.clone(),
            admission: Arc::new(AdmissionGate {
                slots: Semaphore::new(config.ingress_concurrency),
                state: AtomicUsize::new(0),
                released: Notify::new(),
            }),
            health_max_age: config.health_max_age,
            counters: Arc::new(Counters::default()),
        };
        Ok(Self {
            inbox,
            pipeline: Arc::new(pipeline),
            config,
            ingress,
        })
    }

    /// Before startup, handles may admit work while this runtime is still owned.
    /// Dropping the runtime or its run future closes every handle.
    pub fn ingress(&self) -> Ingress {
        self.ingress.clone()
    }

    /// Cancellation closes ingress, drains ready work for a bounded grace period,
    /// then aborts supervised futures. No task is detached and no cursor is advanced.
    /// Corrupt records and invalid store operations stop the runtime instead of retrying.
    pub async fn run(self, stop: CancellationToken) -> Result<ShutdownReport, StoreError> {
        let counters = self.ingress.counters.clone();
        counters.running.store(true, Ordering::Release);
        let work_cancel = CancellationToken::new();
        let _cancel_guard = work_cancel.drop_guard_ref();
        let mut workers = JoinSet::new();
        let mut discovery = JoinSet::new();
        let mut active: BTreeMap<Id, (Arc<Scope>, u64)> = BTreeMap::new();
        // One index covers both ready queues and workers until they are joined.
        // Remember when discovery found more work while the worker owned the scope.
        let mut scheduled = BTreeMap::<Arc<Scope>, bool>::new();
        let mut ready = ReadyScopes::default();
        let mut successor = None;
        let mut stale_discovery = false;
        let mut cursor = None;
        let mut scan = true;
        let mut scan_complete = None;
        let mut scan_next_transition_ms = None;
        // A worker can expose a deadline after the latest page sampled the index.
        let mut local_transition_ms: Option<u64> = None;
        let mut scan_dirty = false;
        let mut scan_needs_restart = false;
        let mut change_epoch = 0u64;
        // A grace period can extend beyond the clock's representable range.
        let mut stopping: Option<Option<Instant>> = None;
        let mut ingress_drained = false;
        let mut shutdown_retry_at = None;
        let poll_interval = self.config.poll_interval;
        let mut poll_at = Instant::now().checked_add(poll_interval);
        let mut wake_at = poll_at;
        let mut ticker = std::pin::pin!(wait_until(wake_at));
        let mut shutdown_timer = std::pin::pin!(wait_until(None));
        let failure = loop {
            if stopping.is_none() && stop.is_cancelled() {
                self.close();
                let deadline = Instant::now().checked_add(self.config.shutdown_grace);
                stopping = Some(deadline);
                shutdown_timer.as_mut().set(wait_until(deadline));
            }
            let shutdown_deadline = stopping.flatten();
            if shutdown_deadline.is_some_and(|deadline| deadline <= Instant::now()) {
                return stop_tasks(&work_cancel, workers, discovery, &counters, None).await;
            }
            let drained_now =
                stopping.is_some() && !ingress_drained && self.ingress.admission.drained();
            if drained_now {
                ingress_drained = true;
                // Keep making progress on the current traversal while an
                // admission is in storage. Once the barrier is closed, only
                // a fresh traversal can prove the drain.
                stale_discovery = !discovery.is_empty();
                discovery.abort_all();
                cursor = None;
                scan = true;
                scan_complete = None;
            }
            while workers.len() < self.config.workers {
                let reserve_for_scan = scan && ready.len() == self.config.ready_capacity;
                let Some(scope) =
                    ready.pop(&mut successor, self.config.query_burst, reserve_for_scan)
                else {
                    break;
                };
                if let Some((deferred, _)) = successor.take() {
                    // Let the pending traversal acquire a slot. Rediscover
                    // the successor too, including if it is behind the cursor.
                    scheduled
                        .remove(deferred.as_ref())
                        .expect("scheduled successor");
                    scan_dirty = true;
                    scan_complete = None;
                }
                *scheduled.get_mut(scope.as_ref()).expect("scheduled scope") = false;
                let inbox = self.inbox.clone();
                let pipeline = self.pipeline.clone();
                let config = self.config.clone();
                // The worker only observes shutdown; the handler gets its own child.
                let cancel = work_cancel.clone();
                let worker_scope = Arc::clone(&scope);
                let worker_counters = counters.clone();
                let id = workers
                    .spawn(async move {
                        run_worker(
                            inbox,
                            pipeline,
                            config,
                            &worker_scope,
                            cancel,
                            worker_counters,
                        )
                        .await
                    })
                    .id();
                active.insert(id, (scope, change_epoch));
                counters.active.store(workers.len(), Ordering::Relaxed);
            }
            let drain_idle = stopping.is_some()
                && ingress_drained
                && workers.is_empty()
                && ready.len() == 0
                && discovery.is_empty()
                && !scan;
            if drain_idle
                && shutdown_retry_at.is_none()
                && (scan_needs_restart || scan_complete.is_none())
            {
                // Transient discovery failures must not make the drain wait
                // for an external-writer poll that can outlast the grace.
                shutdown_retry_at = Instant::now().checked_add(DEFAULT_POLL_INTERVAL);
            }
            if drain_idle
                && shutdown_retry_at.is_none()
                && !scan_needs_restart
                && let Some(cutoff_ms) = scan_complete
            {
                let next_known = scan_next_transition_ms
                    .into_iter()
                    .chain(local_transition_ms)
                    .min();
                let transition_elapsed = |unseen: Option<u64>| {
                    next_known
                        .into_iter()
                        .chain(unseen)
                        .min()
                        .is_some_and(|at| self.inbox.now() >= at)
                };
                // A handler can change another scope through a public Inbox
                // operation. Observe its notification before declaring a drain.
                if self.inbox.changed().now_or_never().is_none() && !transition_elapsed(None) {
                    let check = counters.observe(self.inbox.next_indexed_deadline(cutoff_ms));
                    let response = async {
                        match shutdown_deadline {
                            Some(deadline) => before_deadline(deadline, check).await,
                            None => Some(check.await),
                        }
                    };
                    let transition_at = next_known.and_then(|at| self.inbox.transition_instant(at));
                    let result = tokio::select! {
                        // Keep a definitive response if it is already ready.
                        biased;
                        result = response => result,
                        _ = self.inbox.changed() => None,
                        _ = wait_until(transition_at), if transition_at.is_some() => None,
                    };
                    match result {
                        // Keep definite storage errors returned by the last
                        // poll, even if that poll used up the remaining grace.
                        Some(Err(error @ (StoreError::Corrupt(_) | StoreError::Invalid(_)))) => {
                            break error;
                        }
                        _ if shutdown_deadline
                            .is_some_and(|deadline| Instant::now() >= deadline) =>
                        {
                            continue;
                        }
                        Some(Ok(next)) => {
                            // Either a local write or a timed transition may
                            // have invalidated the traversal during the probe.
                            if self.inbox.changed().now_or_never().is_none()
                                && !transition_elapsed(next)
                            {
                                return Ok(ShutdownReport {
                                    interrupted: 0,
                                    ready_work_drained: !self
                                        .inbox
                                        .repository()
                                        .has_unacknowledged_writes(),
                                });
                            }
                        }
                        Some(Err(_)) => {
                            // Retry only the cheap read, at the default poll
                            // cadence rather than waiting for external polling.
                            // Changes or due deadlines can still trigger a scan.
                            shutdown_retry_at = Instant::now().checked_add(DEFAULT_POLL_INTERVAL);
                            scan_needs_restart = shutdown_retry_at.is_none();
                            continue;
                        }
                        // A change or elapsed transition invalidated this scan.
                        None => {}
                    }
                }
                scan = true;
                scan_complete = None;
            }
            let scan_limit = self.config.ready_capacity.saturating_sub(ready.len());
            if scan && scan_limit > 0 && discovery.is_empty() {
                let inbox = self.inbox.clone();
                let after = cursor.take();
                shutdown_retry_at = None;
                if after.is_none() {
                    // A pending hint acknowledges work from before this
                    // traversal. Don't make it dirty the scan it is covered by,
                    // but still mark the change relative to in-flight workers.
                    if self.inbox.changed().now_or_never().is_some() {
                        change_epoch = change_epoch.wrapping_add(1);
                    }
                    scan_dirty = false;
                    scan_needs_restart = false;
                    scan_next_transition_ms = None;
                }
                if local_transition_ms.is_some_and(|at| at <= self.inbox.now()) {
                    local_transition_ms = None;
                    // A continuation's fixed cutoff cannot see the newly due work.
                    scan_dirty |= after.is_some();
                }
                let discovery_counters = counters.clone();
                discovery.spawn(async move {
                    let result = discovery_counters
                        .observe_with(
                            inbox.discover_page(after.as_ref(), scan_limit, true),
                            |result| match result {
                                Ok(page) => page.record_error.as_ref().map_or(Ok(()), Err),
                                Err(error) => Err(error),
                            },
                        )
                        .await;
                    (after, result)
                });
                scan = false;
                scan_complete = None;
            }
            let next_transition = if scan {
                // Work is already queued for discovery. A timer cannot make
                // room in a full ready queue and must not spin while it waits.
                None
            } else {
                scan_complete
                    .and(scan_next_transition_ms)
                    .into_iter()
                    .chain(local_transition_ms)
                    .min()
                    .and_then(|at| self.inbox.transition_instant(at))
            };
            let next_wake = poll_at
                .into_iter()
                .chain(next_transition)
                .chain(shutdown_retry_at)
                .min();
            if wake_at != next_wake {
                wake_at = next_wake;
                ticker.as_mut().set(wait_until(wake_at));
            }
            tokio::select! {
                _ = stop.cancelled(), if stopping.is_none() => {},
                _ = shutdown_timer.as_mut(), if shutdown_deadline.is_some() => {},
                _ = self.ingress.admission.released.notified(), if stopping.is_some() && !ingress_drained => {},
                joined = workers.join_next_with_id(), if !workers.is_empty() => {
                    if let Some(joined) = joined {
                        let id = match &joined { Ok((id, _)) => *id, Err(error) => error.id() };
                        let (scope, started_at_change) = active.remove(&id).expect("tracked runtime worker");
                        counters.active.store(workers.len(), Ordering::Relaxed);
                        let mut release_without_work = || {
                            if scheduled.remove(scope.as_ref()).expect("scheduled runtime worker") {
                                // A discovery read may be newer than the worker's
                                // idle claim or final settlement, even before join.
                                scan = true;
                                scan_complete = None;
                                scan_dirty = true;
                            }
                        };
                        let status = match observe_worker(joined.map(|(_, result)| result), &counters) {
                            Ok(status) => status,
                            Err(error) => break error,
                        };
                        let wake = match &status {
                            WorkerStatus::Idle(wake) => *wake,
                            WorkerStatus::Settled(work) => work.wake_at(),
                            _ => None,
                        };
                        local_transition_ms = local_transition_ms.into_iter().chain(wake).min();
                        let progressed = match status {
                            WorkerStatus::Idle(_) => {
                                release_without_work();
                                continue;
                            },
                            WorkerStatus::Settled(ScopeWork::Ready(priority)) => {
                                // Joining this worker freed a dispatch slot. Carry
                                // the successor into that dispatch without taking
                                // any slots reserved by the in-flight page.
                                successor = Some((scope, priority));
                                continue;
                            },
                            WorkerStatus::Settled(_) if stopping.is_none() => {
                                release_without_work();
                                continue;
                            },
                            WorkerStatus::Settled(_) | WorkerStatus::Rediscover => true,
                            WorkerStatus::Unavailable | WorkerStatus::Interrupted => false,
                        };
                        scan_complete = None;
                        let overlap = scheduled.remove(scope.as_ref()).expect("scheduled runtime worker");
                        if !progressed {
                            // A trailing page cannot prove the failed scope drained.
                            scan_needs_restart = true;
                        }
                        // Progress, or a change received during an unsuccessful
                        // attempt whose rediscovery overlapped it, needs another
                        // look after unscheduling. An old candidate alone must not
                        // retry a persistent failure without waiting for a poll.
                        if progressed || (overlap && change_epoch != started_at_change) {
                            scan = true;
                            scan_dirty = true;
                        }
                    }
                },
                _ = self.inbox.changed() => {
                    change_epoch = change_epoch.wrapping_add(1);
                    scan = true;
                    scan_complete = None;
                    scan_dirty = true;
                },
                _ = ticker.as_mut(), if discovery.is_empty() && wake_at.is_some() => {
                    let now = Instant::now();
                    let poll_due = poll_at.filter(|&at| at <= now);
                    if let Some(at) = poll_due {
                        poll_at = next_poll(at, now, poll_interval);
                    }
                    let retry_due = shutdown_retry_at.is_some_and(|at| at <= now);
                    if retry_due {
                        shutdown_retry_at = None;
                        if scan_needs_restart {
                            // Work skipped earlier in this traversal needs a
                            // fresh scan, not another continuation from its tail.
                            cursor = None;
                        }
                    }
                    if poll_due.is_some()
                        || next_transition.is_some_and(|at| at <= now)
                        || (retry_due && (scan_needs_restart || scan_complete.is_none()))
                    {
                        scan = true;
                        scan_complete = None;
                    }
                    wake_at = None;
                },
                discovered = discovery.join_next(), if !discovery.is_empty() => {
                    let stale = std::mem::take(&mut stale_discovery);
                    match discovered {
                        Some(Ok((_, Err(error @ (StoreError::Corrupt(_) | StoreError::Invalid(_)))))) => break error,
                        Some(Ok((_, Ok(page)))) => {
                            // A completed pre-barrier page can still supply work.
                            // Fresh claims verify its candidates; its cursor cannot
                            // prove that this traversal covered all admitted work.
                            for candidate in page.candidates {
                                if let Some(overlap) = scheduled.get_mut(&candidate.scope) {
                                    *overlap = true;
                                    continue;
                                }
                                let scope = Arc::new(candidate.scope);
                                ready.push(Arc::clone(&scope), candidate.priority);
                                scheduled.insert(scope, false);
                            }
                            if !stale {
                                scan_needs_restart |= page.record_error.is_some();
                                scan_next_transition_ms = scan_next_transition_ms
                                    .into_iter()
                                    .chain(page.next_transition_ms)
                                    .min();
                                scan = page.next.is_some() || scan_dirty;
                                scan_complete = (page.next.is_none() && !scan_dirty).then_some(page.cutoff_ms);
                                if page.next.is_none() { scan_dirty = false; }
                                cursor = page.next;
                            }
                        },
                        _ if stale => {},
                        failed => {
                            // Retry an IO error from the same key. A crashed task
                            // lost the key, so the next scan starts at the beginning.
                            // Only the latter needs a health observation here.
                            // Keep any scan requested while this page was in flight.
                            // Launching a page clears the request, so a failure
                            // without a new trigger still waits for the next poll.
                            if let Some(Ok((after, Err(_)))) = failed {
                                cursor = after;
                            } else {
                                counters.failed();
                            }
                            scan_complete = None;
                        },
                    }
                },
            }
        };
        self.close();
        stop_tasks(&work_cancel, workers, discovery, &counters, Some(failure)).await
    }

    fn close(&self) {
        self.ingress.admission.close();
    }
}

#[derive(Default)]
struct ReadyScopes {
    normal: VecDeque<Arc<Scope>>,
    query: VecDeque<Arc<Scope>>,
    burst: usize,
}

impl ReadyScopes {
    fn len(&self) -> usize {
        self.normal.len() + self.query.len()
    }

    fn lane(&mut self, priority: Priority) -> &mut VecDeque<Arc<Scope>> {
        match priority {
            Priority::Normal => &mut self.normal,
            Priority::Query => &mut self.query,
        }
    }

    fn push(&mut self, scope: Arc<Scope>, priority: Priority) {
        self.lane(priority).push_back(scope);
    }

    // Treat a successor as the tail of its lane. If a pending scan has no
    // room, leave an unselected successor for rediscovery instead of refilling
    // the freed slot. This lets the scan advance even with sustained backlogs.
    fn pop(
        &mut self,
        successor: &mut Option<(Arc<Scope>, Priority)>,
        query_burst: usize,
        reserve_for_scan: bool,
    ) -> Option<Arc<Scope>> {
        let tail = successor.as_ref().map(|(_, priority)| *priority);
        let normal = !self.normal.is_empty() || tail == Some(Priority::Normal);
        let query = !self.query.is_empty() || tail == Some(Priority::Query);
        let priority = if query && (self.burst < query_burst || !normal) {
            Priority::Query
        } else {
            Priority::Normal
        };
        let scope = if let Some(scope) = self.lane(priority).pop_front() {
            if !reserve_for_scan && let Some((next, priority)) = successor.take() {
                self.push(next, priority);
            }
            scope
        } else {
            successor.take()?.0
        };
        self.burst = match priority {
            Priority::Normal => 0,
            Priority::Query => self.burst.saturating_add(1),
        };
        Some(scope)
    }
}

// Use one-shot waits instead of Interval: advancing a period can overflow
// even when the initial deadline fits, and missed offsets may exceed u64 nanos.
fn next_poll(previous: Instant, now: Instant, period: Duration) -> Option<Instant> {
    let late = now.saturating_duration_since(previous);
    if late < period {
        return previous.checked_add(period);
    }
    let nanos = late.as_nanos() % period.as_nanos();
    let offset = Duration::new(
        (nanos / 1_000_000_000) as u64,
        (nanos % 1_000_000_000) as u32,
    );
    now.checked_add(period - offset)
}

async fn wait_until(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        sleep_until(deadline).await;
    }
}

fn capped_deadline(delay: Duration, cutoff: Instant) -> Instant {
    Instant::now()
        .checked_add(delay)
        .map_or(cutoff, |deadline| deadline.min(cutoff))
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.close();
        self.ingress
            .counters
            .running
            .store(false, Ordering::Release);
        self.ingress.counters.active.store(0, Ordering::Relaxed);
    }
}

type DiscoveryResult = (Option<DiscoveryCursor>, Result<DiscoveryPage, StoreError>);

async fn stop_tasks(
    cancel: &CancellationToken,
    mut workers: JoinSet<Result<WorkerStatus, StoreError>>,
    mut discovery: JoinSet<DiscoveryResult>,
    counters: &Counters,
    mut failure: Option<StoreError>,
) -> Result<ShutdownReport, StoreError> {
    cancel.cancel();
    // Abort both sets before waiting, but retain completed task results.
    discovery.abort_all();
    workers.abort_all();
    let mut interrupted = 0;
    while let Some(joined) = workers.join_next().await {
        counters.active.store(workers.len(), Ordering::Relaxed);
        match observe_worker(joined, counters) {
            Ok(WorkerStatus::Interrupted) => interrupted += 1,
            Ok(_) => {}
            Err(error) => {
                failure.get_or_insert(error);
            }
        }
    }
    // At most one discovery page is in flight.
    match discovery.join_next().await {
        Some(Ok((_, Err(error @ (StoreError::Corrupt(_) | StoreError::Invalid(_)))))) => {
            failure.get_or_insert(error);
        }
        Some(Err(error)) if error.is_panic() => counters.failed(),
        _ => {}
    }
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(ShutdownReport {
        interrupted,
        ready_work_drained: false,
    })
}

enum WorkerStatus {
    Settled(ScopeWork),
    Rediscover,
    Idle(Option<u64>),
    Interrupted,
    Unavailable,
}

fn observe_worker(
    joined: Result<Result<WorkerStatus, StoreError>, JoinError>,
    counters: &Counters,
) -> Result<WorkerStatus, StoreError> {
    match joined {
        Ok(Ok(status)) => Ok(status),
        Ok(Err(error @ (StoreError::Corrupt(_) | StoreError::Invalid(_)))) => Err(error),
        // Worker IO already records storage observations.
        Ok(Err(_)) => Ok(WorkerStatus::Unavailable),
        Err(error) if error.is_cancelled() => Ok(WorkerStatus::Interrupted),
        Err(_) => {
            increment(&counters.panicked);
            Ok(WorkerStatus::Unavailable)
        }
    }
}

async fn run_worker(
    inbox: Inbox,
    pipeline: Arc<Pipeline>,
    config: RuntimeConfig,
    scope: &Scope,
    cancel: CancellationToken,
    counters: Arc<Counters>,
) -> Result<WorkerStatus, StoreError> {
    if cancel.is_cancelled() {
        return Ok(WorkerStatus::Interrupted);
    }
    let (claim, expires_at_ms) = match counters
        .observe(inbox.claim_for_runtime(scope, config.lease_duration, config.max_attempts))
        .await?
    {
        ClaimOutcome::Claimed(grant) => grant,
        ClaimOutcome::Unavailable { scan_jobs, wake_at } => {
            return Ok(if scan_jobs {
                WorkerStatus::Rediscover
            } else {
                WorkerStatus::Idle(wake_at)
            });
        }
        ClaimOutcome::AttemptLimit {
            sequence,
            kind,
            attempts,
            follow_up,
        } => {
            log_failure(scope, sequence, kind, attempts, "hold", "attempt_limit");
            increment(&counters.held);
            return settle_follow_up(&inbox, scope, &counters, follow_up).await;
        }
    };
    let sequence = claim.entry.sequence;
    let context = Context::from_claim(claim, cancel.child_token());
    let fence = context.fence;
    let interval = config.lease_duration / 3;
    // If the handler's deadline cannot fit, any representable lease expires first.
    let deadline = Instant::now().checked_add(config.handler_timeout);
    let active_cutoff = |lease: Instant| deadline.map_or(lease, |handler| handler.min(lease));
    let mut lease_deadline = inbox.lease_deadline(expires_at_ms)?;
    let mut cutoff = active_cutoff(lease_deadline);
    // Dispatch is polled by this worker, but borrows the latest cutoff across
    // renewals. The lock is never held while calling or polling application code.
    let phase_cutoff = Mutex::new(cutoff);
    // Keep a completed failure outside the future: a later cleanup can
    // still be pending when the handler's deadline stops polling it.
    let mut outcome = PipelineOutcome {
        result: Ok(()),
        panicked: false,
    };
    let timed_out = {
        // The worker owns the handler future so joining an aborted worker
        // also drops its handler. A completed poll still classifies panics.
        let can_enter = || {
            if cancel.is_cancelled() {
                return false;
            }
            let cutoff = *phase_cutoff.lock().expect("dispatch cutoff lock");
            Instant::now() < cutoff
        };
        let dispatch = pipeline.dispatch(&context, can_enter, &mut outcome);
        tokio::pin!(dispatch);
        let _guard = context.cancel.drop_guard_ref();
        loop {
            // Renewal and dispatch share the last acknowledged persisted expiry.
            let renew_at = lease_deadline.checked_sub(config.lease_duration - interval);
            let renewal = async {
                wait_until(renew_at.filter(|&at| at > Instant::now())).await;
                let budget = StorageBudget::until(
                    capped_deadline(interval, lease_deadline),
                    "inbox lease renewal timed out",
                );
                counters
                    .observe(inbox.renew_fenced(scope, fence, config.lease_duration, Some(budget)))
                    .await
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(WorkerStatus::Interrupted),
                result = before_deadline(cutoff, &mut dispatch) => {
                    if cancel.is_cancelled() {
                        return Ok(WorkerStatus::Interrupted);
                    }
                    let now = Instant::now();
                    if now >= lease_deadline {
                        return Err(StoreError::LeaseLost);
                    }
                    break Some(match result {
                        Some(()) => deadline.is_some_and(|at| now >= at),
                        None if deadline.is_some_and(|deadline| deadline <= lease_deadline) => true,
                        None => return Err(StoreError::LeaseLost),
                    });
                }
                // A handler due to stop by the renewal instant does not need
                // a second timer. A currently due renewal has no timer.
                renewal = renewal, if renew_at.is_none_or(|at| at < cutoff) => match renewal {
                    Ok(expires) => {
                        lease_deadline = inbox.lease_deadline(expires)?;
                        cutoff = active_cutoff(lease_deadline);
                        *phase_cutoff.lock().expect("dispatch cutoff lock") = cutoff;
                    }
                    Err(StoreError::JobCancelled) => {
                        context.cancel.cancel();
                        *phase_cutoff.lock().expect("dispatch cutoff lock") = Instant::now();
                        // A job may replace itself in its final transition while
                        // the engine is releasing its render lease. Its further
                        // commits are fenced, but let it finish cooperative cleanup.
                        let _ = before_deadline(capped_deadline(interval, cutoff), &mut dispatch).await;
                        break None;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
    };
    let Some(timed_out) = timed_out else {
        counters.observe(inbox.release_claim(scope, fence)).await?;
        return Ok(WorkerStatus::Rediscover);
    };
    if timed_out {
        outcome.fail(HandlerError::Timeout);
    }
    let follow_up = match outcome.result {
        Ok(()) => {
            let follow_up = counters
                .observe(inbox.complete_fenced(scope, fence))
                .await?;
            increment(&counters.completed);
            follow_up
        }
        Err(error) => {
            let decision = match &pipeline.errors {
                Some(policy) => {
                    catch_unwind(AssertUnwindSafe(|| policy.retry_schedule(&context, &error)))
                }
                None => Ok(DefaultErrorPolicy.retry_schedule(&context, &error)),
            };
            let (retry, reason, category, panic) = match decision {
                Ok(retry) => {
                    let reason: &(dyn std::fmt::Display + Sync) = &error;
                    let category = match error {
                        HandlerError::Rejected(_) => "rejected",
                        HandlerError::Retry { .. } => "retry",
                        HandlerError::Timeout => "timeout",
                        HandlerError::Panic => "panic",
                    };
                    (retry, reason, category, outcome.panicked)
                }
                Err(_) => {
                    let reason: &(dyn std::fmt::Display + Sync) = &"event error policy panicked";
                    (None, reason, "policy_panic", true)
                }
            };
            let retry = retry.filter(|_| context.attempt < config.max_attempts);
            let settlement = counters
                .observe(inbox.fail_worker(scope, fence, reason, retry))
                .await?;
            log_failure(
                scope,
                sequence,
                context.envelope.event.kind(),
                context.attempt,
                if settlement.retry_scheduled {
                    "retry"
                } else {
                    "hold"
                },
                category,
            );
            increment(if settlement.retry_scheduled {
                &counters.retried
            } else {
                &counters.held
            });
            if panic {
                increment(&counters.panicked);
            }
            settlement.follow_up
        }
    };
    settle_follow_up(&inbox, scope, &counters, follow_up).await
}

async fn settle_follow_up(
    inbox: &Inbox,
    scope: &Scope,
    counters: &Counters,
    follow_up: FollowUp,
) -> Result<WorkerStatus, StoreError> {
    let work = match follow_up {
        FollowUp::Known(work) => work,
        FollowUp::Refresh => {
            // Count the acknowledged settlement first, then keep the scope
            // owned for one bounded refresh.
            match counters.observe(inbox.refresh_scope(scope)).await {
                Ok(work) => work,
                Err(error @ (StoreError::Corrupt(_) | StoreError::Invalid(_))) => {
                    return Err(error);
                }
                Err(_) => return Ok(WorkerStatus::Rediscover),
            }
        }
    };
    Ok(WorkerStatus::Settled(work))
}

fn log_failure(
    scope: &Scope,
    sequence: u64,
    event_kind: EventKind,
    attempt: u32,
    decision: &'static str,
    category: &'static str,
) {
    tracing::warn!(
        scope = scope_fingerprint(scope).as_deref(),
        sequence,
        event_kind = ?event_kind,
        attempt,
        decision,
        category,
        "event handler failed"
    );
}
