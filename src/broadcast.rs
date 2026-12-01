//! Durable, bounded broadcasts using render, album and forward/copy journals.
use std::{
    borrow::{Borrow, Cow},
    cmp::Ordering,
    collections::BTreeMap,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    engine::{Engine, EngineError, Transition},
    event::Event,
    inbox::RetrySchedule,
    model::{Scope, Target},
    runtime::{Context, Handler, HandlerError},
    scheduler::{JobId, Mutation, Schedule},
    store::{
        OperationId, PayloadSizeError, ScopeSnapshot, State, StorageBudget, StoreError,
        check_broadcast_request,
    },
    transport::TransportError,
};

mod delivery;
mod process;
mod request;
pub use delivery::{Blockage, Domain, Evidence};
use delivery::{Completion, Dispatch};
use request::RecipientIds;
pub use request::{AlbumTemplate, Delivery, ForwardTemplate, RecipientCommand, Request};

pub const EVENT: &str = "uigram.broadcast.next";
const KEY: &str = "uigram.broadcast";
const CONTROL_PREFIX: &str = "broadcast-control:";
const MAX_FAILURE_SAMPLES: usize = 1024;
pub(crate) const MAX_FAILURE_REASON_CHARS: usize = 512;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recipient {
    /// Strictly increasing, stable key; never a shifting numeric page offset.
    pub key: String,
    pub target: Target,
}
impl std::fmt::Debug for Recipient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BroadcastRecipient").finish_non_exhaustive()
    }
}

fn unique_destinations(recipients: &[Recipient]) -> bool {
    let mut direction = None;
    for [a, b] in recipients.array_windows::<2>() {
        let order = a.target.cmp(&b.target);
        if order == Ordering::Equal {
            return false;
        }
        if *direction.get_or_insert(order) != order {
            // An unordered audience needs a sorted index, not another sort
            // of the owned rows or a copy of their destination data.
            let mut targets: Vec<_> = recipients.iter().map(|row| &row.target).collect();
            targets.sort_unstable();
            return targets.array_windows::<2>().all(|[a, b]| a != b);
        }
    }
    true
}

#[derive(Debug, Clone)]
pub struct Page {
    pub recipients: Vec<Recipient>,
    pub done: bool,
}

/// Implementations must retain snapshot semantics across restarts, exclude opted-out
/// recipients before returning them, and return each destination at most once across
/// the campaign. Keys use Rust string/UTF-8 byte order and must be strictly greater
/// than `after`. The broadcaster supplies a positive `limit`; pages must not exceed
/// it, and empty pages must be terminal.
#[async_trait]
pub trait RecipientSource: Send + Sync + 'static {
    async fn page(
        &self,
        snapshot: &Value,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Page, HandlerError>;
}

/// Immutable explicit audience for small campaigns and offline previews.
/// Large applications should implement RecipientSource with database keyset queries.
pub struct StaticAudience(Box<[Recipient]>);

impl StaticAudience {
    pub fn new(mut recipients: Vec<Recipient>) -> Result<Self, BroadcastError> {
        let invalid =
            || BroadcastError::Invalid("duplicate audience destination/key or empty key".into());
        recipients.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        if recipients.first().is_some_and(|row| row.key.is_empty())
            || recipients.array_windows::<2>().any(|[a, b]| a.key == b.key)
            || !unique_destinations(&recipients)
        {
            return Err(invalid());
        }
        Ok(Self(recipients.into_boxed_slice()))
    }

    /// Borrow recipients in key order, strictly after `after` (or from the
    /// start when it is `None`). The cursor need not be a key in the audience.
    pub fn recipients_after(&self, after: Option<&str>) -> &[Recipient] {
        let start = after.map_or(0, |key| {
            self.0.partition_point(|row| row.key.as_str() <= key)
        });
        &self.0[start..]
    }
}

#[async_trait]
impl RecipientSource for StaticAudience {
    async fn page(
        &self,
        _: &Value,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Page, HandlerError> {
        let rows = self.recipients_after(after);
        let count = rows.len().min(limit);
        Ok(Page {
            recipients: rows[..count].to_vec(),
            done: count == rows.len(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub batch_size: usize,
    pub max_request_bytes: usize,
    pub max_cursor_bytes: usize,
    pub failure_samples: usize,
    /// Bound for optional exact evidence retained when a dispatch needs resolution.
    pub max_evidence_bytes: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            batch_size: 32,
            max_request_bytes: 256 * 1024,
            max_cursor_bytes: 512,
            failure_samples: 32,
            max_evidence_bytes: 8 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    Running,
    Paused,
    /// Resolve the active command's journal, then explicitly resume this campaign.
    AwaitingResolution,
    Cancelled,
    Complete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub recipient: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
    pub request: Request,
    pub status: Status,
    pub cursor: Option<String>,
    pub delivered: u64,
    pub forbidden: u64,
    /// Recipients with durable evidence that only part of the batch was sent.
    pub partial: u64,
    /// Recipients whose complete receipt proves nothing was sent.
    pub skipped: u64,
    /// Frozen before dispatch so recovery does not depend on another audience read.
    pub active: Option<Recipient>,
    /// The frozen recipient came last on a terminal audience page.
    pub active_is_last: bool,
    pub blocked: Option<Blockage>,
    /// Bounded samples; counters cover every completed recipient.
    pub failures: Vec<Failure>,
}

impl Progress {
    fn completed_recipients(&self) -> Option<u64> {
        self.delivered
            .checked_add(self.forbidden)?
            .checked_add(self.partial)?
            .checked_add(self.skipped)
    }

    fn record_completion(&mut self, completion: Completion, failure_samples: usize) {
        let failure = match completion {
            Completion::Delivered => {
                self.delivered += 1;
                None
            }
            Completion::Partial(failure) => {
                self.partial += 1;
                failure
            }
            Completion::Skipped => {
                self.skipped += 1;
                None
            }
            Completion::Forbidden(reason) => {
                self.forbidden += 1;
                reason
            }
        };
        let recipient = self.active.take().expect("completed recipient");
        if let Some(mut reason) = failure
            && self.failures.len() < failure_samples
        {
            if let Some((end, _)) = reason.char_indices().nth(MAX_FAILURE_REASON_CHARS) {
                reason.truncate(end);
            }
            reason.shrink_to(MAX_FAILURE_REASON_CHARS * char::MAX.len_utf8());
            self.failures.push(Failure {
                recipient: recipient.key.clone(),
                reason,
            });
        }
        self.cursor = Some(recipient.key);
        if std::mem::take(&mut self.active_is_last) {
            self.status = Status::Complete;
        }
    }
}

#[derive(Debug, Error)]
pub enum BroadcastError {
    #[error(transparent)]
    Engine(#[from] EngineError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Album(#[from] crate::album::Error),
    #[error(transparent)]
    Forward(#[from] crate::forwarding::journal::Error),
    #[error("invalid broadcast: {0}")]
    Invalid(String),
}

/// Route EVENT internal events to this same configured instance (or an equivalent
/// instance after restart). All recipients use the control scope's bot identity.
#[derive(Clone)]
pub struct Broadcaster {
    engine: Engine,
    config: Config,
    clock: crate::time::Clock,
    sources: BTreeMap<String, Arc<dyn RecipientSource>>,
    albums: Option<Arc<delivery::Albums>>,
    forwards: Option<Arc<delivery::Forwards>>,
}

impl Broadcaster {
    pub fn new(engine: Engine, config: Config) -> Result<Self, BroadcastError> {
        if !(1..=1024).contains(&config.batch_size)
            || config.max_request_bytes == 0
            || config.max_cursor_bytes == 0
            || config.failure_samples > MAX_FAILURE_SAMPLES
            || !(4..=16 * 1024 * 1024).contains(&config.max_evidence_bytes)
        {
            return Err(BroadcastError::Invalid(
                "positive bounds, batch <=1024 and samples <=1024 required".into(),
            ));
        }
        Ok(Self {
            engine,
            config,
            clock: crate::time::Clock::new(),
            sources: BTreeMap::new(),
            albums: None,
            forwards: None,
        })
    }

    pub fn register(
        &mut self,
        id: String,
        source: Arc<dyn RecipientSource>,
    ) -> Result<(), BroadcastError> {
        if id.is_empty() || id.len() > 128 || self.sources.contains_key(&id) {
            return Err(BroadcastError::Invalid(
                "invalid or duplicate source identifier".into(),
            ));
        }
        self.sources.insert(id, source);
        Ok(())
    }

    /// This scope is control metadata only; it sends no message to the owner.
    pub fn control_scope(base: &Scope, id: Uuid) -> Scope {
        Scope {
            viewport: format!("{CONTROL_PREFIX}{id}"),
            bot: base.bot,
            target: base.target.clone(),
            owner: base.owner,
        }
    }

    /// Atomically persist the immutable request and its first continuation job.
    /// Concurrent submissions of the same request return the same scope without
    /// replacing progress or its job. Source and delivery backends are required
    /// to install a new campaign, not to acknowledge a retained submission.
    pub async fn start(
        &self,
        base: &Scope,
        request: Request,
        cancel: &CancellationToken,
    ) -> Result<Scope, BroadcastError> {
        let budget = self.engine.storage_budget("broadcast start timed out")?;
        let scope = Self::control_scope(base, request.id);
        request.validate_control(&scope)?;
        let mut validated = false;
        let mut lease_poll = Duration::from_millis(10);
        let progress = Progress {
            request,
            status: Status::Running,
            cursor: None,
            delivered: 0,
            forbidden: 0,
            partial: 0,
            skipped: 0,
            active: None,
            active_is_last: false,
            blocked: None,
            failures: vec![],
        };
        loop {
            let snapshot = self.read_control_before(&scope, budget, cancel).await?;
            require_control_state(snapshot.state())?;
            if snapshot.state().broadcast.is_some() {
                let (old, _) = self.load_progress(
                    snapshot.state().broadcast.as_deref(),
                    &mut RecipientIds::new(&scope),
                )?;
                if !old.request.same_submission(&progress.request)? {
                    return Err(BroadcastError::Invalid(
                        "broadcast ID already has a different immutable request".into(),
                    ));
                }
                return Ok(scope);
            }
            let record = snapshot.view();
            record.handoff.require_available(&scope)?;
            // An overlapping initializer may already own the render lease
            // without having installed the request yet.
            if let Some(lease) = record.lease {
                let remaining = lease.expires_at_ms.saturating_sub(self.clock.now());
                if remaining != 0 {
                    let wait = lease_poll.min(Duration::from_millis(remaining));
                    let wake = budget.cutoff().min(tokio::time::Instant::now() + wait);
                    tokio::select! { biased;
                        _ = cancel.cancelled() => return Err(EngineError::Cancelled.into()),
                        _ = tokio::time::sleep_until(wake) => {}
                    }
                    lease_poll = (lease_poll * 2).min(Duration::from_millis(250));
                    continue;
                }
            }
            if !validated {
                let request = &progress.request;
                if !self.sources.contains_key(&request.source) {
                    return Err(BroadcastError::Invalid("registered source required".into()));
                }
                request.validate_submission(base.bot)?;
                self.validate_backend(base.bot, &request.delivery)?;
                self.check_request_bound(request)?;
                validated = true;
            }
            let mut transition = Self::transition(snapshot.revision(), Box::new(progress.clone()));
            transition.jobs.push(next_job(progress.request.id));
            match self
                .engine
                .transition_from_before(snapshot, transition, None, Some(budget.cutoff()), cancel)
                .await
            {
                Ok(_) => return Ok(scope),
                Err(EngineError::Store(StoreError::Busy { .. } | StoreError::Conflict)) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Read progress using the engine's storage I/O budget.
    pub async fn status(&self, scope: &Scope) -> Result<Progress, BroadcastError> {
        let budget = self
            .engine
            .storage_budget("broadcast status read timed out")?;
        budget
            .wait(self.engine.repository().read_state_projected(scope, |row| {
                let ids = &mut RecipientIds::new(scope);
                match row.map(|(_, state)| state) {
                    Some(Cow::Borrowed(state)) => self
                        .load_progress(state.broadcast.as_deref(), ids)
                        .map(|(progress, _)| progress.clone()),
                    Some(Cow::Owned(state)) => self
                        .load_progress(state.broadcast, ids)
                        .map(|(progress, _)| *progress),
                    None => Err(Self::missing_progress()),
                }
            }))
            .await?
    }

    /// Pause/cancel do not retract an already accepted external request. A resume
    /// reuses recipient journals, including any delivery preceding its checkpoint.
    /// A consistent terminal journal result accounts for the frozen recipient
    /// in this status change. A reviewed `NotSent` also accounts for a retained
    /// definite refusal, without a failure sample if its reason was omitted.
    /// If it was the last recipient, no continuation is needed.
    pub async fn set_status(
        &self,
        scope: &Scope,
        status: Status,
        cancel: &CancellationToken,
    ) -> Result<(), BroadcastError> {
        let snapshot = self.read_control(scope, cancel).await?;
        let (progress, _) = self.load_progress(
            snapshot.state().broadcast.as_deref(),
            &mut RecipientIds::new(scope),
        )?;
        if progress.status == status {
            return Ok(());
        }
        if matches!(progress.status, Status::Complete | Status::Cancelled)
            || matches!(status, Status::Complete | Status::AwaitingResolution)
        {
            return Err(BroadcastError::Invalid(
                "terminal broadcast cannot be resumed or manually completed".into(),
            ));
        }
        require_control_state(snapshot.state())?;
        let mut progress = Box::new(progress.clone());
        progress.status = status;
        if status == Status::Running
            && let Some(blocked) = progress.blocked.take()
        {
            self.resume_resolution(scope, &mut progress, blocked, cancel)
                .await?;
        }
        let job = match progress.status {
            Status::Running => Some(next_job(progress.request.id)),
            Status::Complete => None,
            _ => Some(Mutation::Cancel(job_id())),
        };
        let mut transition = Self::transition(snapshot.revision(), progress);
        transition.jobs.extend(job);
        self.engine
            .transition_from(snapshot, transition, None, cancel)
            .await?;
        Ok(())
    }

    fn missing_progress() -> BroadcastError {
        BroadcastError::Invalid("broadcast does not exist".into())
    }

    fn load_progress<T: Borrow<Progress>>(
        &self,
        progress: Option<T>,
        ids: &mut RecipientIds<'_>,
    ) -> Result<(T, Option<OperationId>), BroadcastError> {
        let progress = progress.ok_or_else(Self::missing_progress)?;
        let active_id = self.validate_progress(progress.borrow(), ids)?;
        Ok((progress, active_id))
    }

    async fn read_control(
        &self,
        scope: &Scope,
        cancel: &CancellationToken,
    ) -> Result<ScopeSnapshot, BroadcastError> {
        let budget = self
            .engine
            .storage_budget("broadcast control read timed out")?;
        self.read_control_before(scope, budget, cancel).await
    }

    async fn read_control_before(
        &self,
        scope: &Scope,
        budget: StorageBudget,
        cancel: &CancellationToken,
    ) -> Result<ScopeSnapshot, BroadcastError> {
        budget
            .read_cancellable(
                self.engine.repository().load_snapshot(scope),
                cancel,
                || EngineError::Cancelled.into(),
            )
            .await
    }

    fn check_request_bound(&self, request: &Request) -> Result<(), BroadcastError> {
        check_broadcast_request(request, self.config.max_request_bytes).map_err(|error| {
            BroadcastError::Invalid(
                match error {
                    PayloadSizeError::TooLarge => "broadcast request exceeds configured size limit",
                    PayloadSizeError::TooDeep => "broadcast request exceeds record nesting limit",
                    PayloadSizeError::Encoding => "could not serialize broadcast request",
                }
                .into(),
            )
        })
    }

    fn transition(revision: u64, progress: Box<Progress>) -> Transition {
        Transition {
            expected_revision: Some(revision),
            broadcast: Some(progress),
            ..Default::default()
        }
    }

    fn handler_error(&self, error: BroadcastError) -> HandlerError {
        let schedule = match &error {
            BroadcastError::Album(error) => delivery::retry_schedule(error),
            BroadcastError::Forward(error) => delivery::retry_schedule(error),
            BroadcastError::Transport(
                TransportError::FloodWait(at) | TransportError::QuotaWait(at),
            ) => Some(RetrySchedule::At(*at)),
            BroadcastError::Transport(TransportError::Retryable(_)) => {
                Some(RetrySchedule::After(Duration::from_secs(1)))
            }
            BroadcastError::Store(
                StoreError::Unavailable(_)
                | StoreError::Busy { .. }
                | StoreError::Conflict
                | StoreError::LeaseLost,
            )
            | BroadcastError::Engine(
                EngineError::Store(
                    StoreError::Unavailable(_)
                    | StoreError::Busy { .. }
                    | StoreError::Conflict
                    | StoreError::LeaseLost,
                )
                | EngineError::Cancelled
                | EngineError::Transport(TransportError::Retryable(_) | TransportError::Uncertain(_)),
            ) => Some(RetrySchedule::After(Duration::from_secs(1))),
            BroadcastError::Engine(EngineError::Rate(error)) if error.is_retryable() => {
                Some(RetrySchedule::After(Duration::from_secs(1)))
            }
            BroadcastError::Engine(error) => error.retry_schedule(),
            _ => None,
        };
        match schedule {
            Some(schedule) => HandlerError::Retry {
                message: error.to_string(),
                schedule,
            },
            None => HandlerError::Rejected(error.to_string()),
        }
    }
}

#[async_trait]
impl Handler for Broadcaster {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        self.process(context).await
    }
}

fn require_control_state(state: &State) -> Result<(), StoreError> {
    if state.desired.is_some()
        || !state.observed.is_empty()
        || !state.pending.is_empty()
        || state.needs_reconcile
    {
        return Err(StoreError::Invalid(
            "broadcast control scope cannot contain render work".into(),
        ));
    }
    Ok(())
}

fn job_id() -> JobId {
    JobId(KEY.into())
}
fn next_job(id: Uuid) -> Mutation {
    Mutation::Schedule(Schedule::once(
        job_id(),
        EVENT.into(),
        serde_json::json!(id),
        0,
    ))
}
