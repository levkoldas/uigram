//! Persistent internal jobs. Due work joins the ordinary authorized event pipeline.
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, BinaryHeap, HashSet},
    fmt::NumBuffer,
    num::NonZeroU64,
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    codec::json_values_equal,
    event::{Envelope, Event, EventId},
    inbox::{Entry, EntryStatus, Inbox, Partition, QueueEventRef, QueuePayloadRef, ReceiptOutcome},
    model::Scope,
    store::{
        InboxView, Lease, PayloadSizeError, StoreError, check_schedule_payload, inbox_event_size,
        internal_payload_fits,
    },
};

mod calendar;
pub use calendar::{Calendar, Time, Weekday};
mod wire;
#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(crate) use wire::{JobCompletion, ReadJobProjection, StoredJob, WireJob};
pub(crate) use wire::{StoredSchedule, WireSchedule};

pub(crate) const EVENT_ID_PREFIX: &str = "job:";

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JobId(pub String);

impl JobId {
    fn valid(&self) -> bool {
        valid_job_id(&self.0)
    }
}

fn valid_job_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
}

/// The recurrence of a submitted job. Fixed-rate jobs skip missed ticks after completion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Recurrence {
    Once,
    FixedRate(NonZeroU64),
    Calendar(Calendar),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    pub id: JobId,
    /// Identifies the current submission. Use a fresh token when rescheduling.
    pub token: Uuid,
    pub name: String,
    #[serde(deserialize_with = "crate::codec::json_value::deserialize")]
    pub payload: Arc<serde_json::Value>,
    pub due_at_ms: u64,
    pub recurrence: Recurrence,
}

impl PartialEq for Schedule {
    fn eq(&self, other: &Self) -> bool {
        let Self {
            id,
            token,
            name,
            payload,
            due_at_ms,
            recurrence,
        } = self;
        id == &other.id
            && token == &other.token
            && name == &other.name
            && due_at_ms == &other.due_at_ms
            && recurrence == &other.recurrence
            && json_values_equal(payload, &other.payload)
    }
}

impl Eq for Schedule {}

impl Schedule {
    pub fn once(id: JobId, name: String, payload: serde_json::Value, due_at_ms: u64) -> Self {
        Self::once_with_token(id, Uuid::new_v4(), name, payload, due_at_ms)
    }

    pub(crate) fn once_with_token(
        id: JobId,
        token: Uuid,
        name: String,
        payload: serde_json::Value,
        due_at_ms: u64,
    ) -> Self {
        Self {
            id,
            token,
            name,
            payload: payload.into(),
            due_at_ms,
            recurrence: Recurrence::Once,
        }
    }

    /// Start a recurring civil-time job at the first occurrence at or after
    /// `not_before_ms` (UTC Unix milliseconds).
    pub fn calendar(
        id: JobId,
        name: String,
        payload: serde_json::Value,
        rule: Calendar,
        not_before_ms: u64,
    ) -> Result<Self, StoreError> {
        let due_at_ms = rule
            .next_at_or_after(not_before_ms)
            .ok_or_else(|| StoreError::Invalid("calendar deadline exhausted".into()))?;
        Ok(Self {
            recurrence: Recurrence::Calendar(rule),
            ..Self::once(id, name, payload, due_at_ms)
        })
    }

    /// Check a handoff schedule without reinterpreting its persisted deadline.
    pub(crate) fn validate_retained(&self, limits: &Limits) -> Result<(), StoreError> {
        if !self.id.valid() {
            return Err(StoreError::Invalid("invalid job ID".into()));
        }
        self.validate_identity()?;
        self.validate_payload(limits)?;
        if let Recurrence::Calendar(calendar) = &self.recurrence
            && !calendar.valid_retained_deadline(self.due_at_ms)
        {
            return Err(StoreError::Invalid(
                "invalid retained calendar deadline".into(),
            ));
        }
        Ok(())
    }

    fn validate_identity(&self) -> Result<(), StoreError> {
        validate_job_identity(&self.name, self.token)
    }

    fn validate_payload(&self, limits: &Limits) -> Result<(), StoreError> {
        check_schedule_payload(self, limits.max_job_bytes).map_err(|error| {
            StoreError::Invalid(
                match error {
                    PayloadSizeError::TooLarge => "scheduled job exceeds configured size limit",
                    PayloadSizeError::TooDeep => "scheduled job exceeds record nesting limit",
                    PayloadSizeError::Encoding => "could not serialize scheduled job",
                }
                .into(),
            )
        })
    }

    pub(crate) fn validate_calendar_deadline(&self) -> Result<(), StoreError> {
        if let Recurrence::Calendar(calendar) = &self.recurrence {
            calendar.validate_due(self.due_at_ms)?;
        }
        Ok(())
    }
}

fn validate_job_identity(name: &str, token: Uuid) -> Result<(), StoreError> {
    if !valid_job_name(name) || token.is_nil() {
        return Err(StoreError::Invalid(
            "invalid job name/revision token".into(),
        ));
    }
    Ok(())
}

fn validate_retained_identity(id: &str, name: &str, token: Uuid) -> Result<(), StoreError> {
    if !valid_job_id(id) {
        return Err(StoreError::Corrupt("invalid retained job ID".into()));
    }
    validate_job_identity(name, token).map_err(|error| StoreError::Corrupt(error.to_string()))
}

#[derive(Debug, Clone)]
pub enum Mutation {
    Schedule(Schedule),
    Cancel(JobId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnsureOutcome {
    Installed,
    Unchanged,
}

#[derive(Clone, Copy)]
pub(crate) enum ExistingJob {
    Replace,
    InstallIfInactive,
}

impl Mutation {
    fn id(&self) -> &JobId {
        match self {
            Self::Schedule(schedule) => &schedule.id,
            Self::Cancel(id) => id,
        }
    }

    pub(crate) fn prepare<'a>(
        &'a self,
        partition: InboxView<'_>,
        limits: &Limits,
        mode: ExistingJob,
    ) -> Result<Option<PreparedMutation<'a>>, StoreError> {
        validate_limits(limits)?;
        if !self.id().valid() {
            return Err(invalid_mutation_id());
        }
        self.prepare_inner(partition.jobs, limits, mode, |revision| {
            retained_revisions(partition.queue).any(|queued| queued == revision)
        })
    }

    fn prepare_inner<'a>(
        &'a self,
        jobs: &BTreeMap<JobId, Job>,
        limits: &Limits,
        mode: ExistingJob,
        revision_retained: impl FnOnce((&'a str, &'a Uuid)) -> bool,
    ) -> Result<Option<PreparedMutation<'a>>, StoreError> {
        let existing = jobs.get(self.id());
        match self {
            Self::Cancel(_) => {
                if !existing
                    .is_some_and(|job| matches!(job.phase, Phase::Scheduled | Phase::Queued))
                {
                    return Ok(None);
                }
            }
            Self::Schedule(schedule) => {
                if let (ExistingJob::InstallIfInactive, Some(job)) = (mode, existing) {
                    if !matches!(job.phase, Phase::Cancelled | Phase::Rejected) {
                        return Ok(None);
                    }
                    if job.schedule.token == schedule.token {
                        return Err(StoreError::Invalid(
                            "reinstalling a terminal job requires a new revision token".into(),
                        ));
                    }
                }
                schedule.validate_identity()?;
                if let Some(job) = existing {
                    if job.schedule.token == schedule.token {
                        // An exact retry preserves the retained revision even
                        // after job limits or the time-zone database change.
                        if &job.schedule == schedule {
                            return Ok(None);
                        }
                        return Err(StoreError::Invalid(
                            "changed job requires a new revision token".into(),
                        ));
                    }
                } else if jobs.len() >= limits.jobs_per_scope {
                    return Err(StoreError::Capacity);
                }
                if revision_retained((schedule.id.0.as_str(), &schedule.token)) {
                    return Err(StoreError::Invalid(
                        "job revision token is still retained in the inbox".into(),
                    ));
                }
                schedule.validate_payload(limits)?;
                schedule.validate_calendar_deadline()?;
            }
        }
        Ok(Some(PreparedMutation(self)))
    }
}

pub(crate) struct PreparedMutation<'a>(&'a Mutation);

impl PreparedMutation<'_> {
    /// Apply to the same snapshot that authorized this mutation.
    pub(crate) fn apply(self, partition: &mut Partition) {
        self.apply_jobs(&mut partition.jobs);
    }

    fn apply_jobs(self, jobs: &mut BTreeMap<JobId, Job>) {
        match self.0 {
            Mutation::Cancel(id) => {
                jobs.get_mut(id).expect("checked job to cancel").phase = Phase::Cancelled;
            }
            Mutation::Schedule(schedule) => {
                let next = Job::scheduled(schedule);
                if let Some(job) = jobs.get_mut(&schedule.id) {
                    *job = next;
                } else {
                    jobs.insert(schedule.id.clone(), next);
                }
            }
        }
    }
}

pub(crate) const DEFAULT_JOBS_PER_SCOPE: usize = 128;

#[derive(Debug, Clone)]
pub struct Limits {
    pub jobs_per_scope: usize,
    /// Maximum encoded size of a job submission in the storage format.
    pub max_job_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            jobs_per_scope: DEFAULT_JOBS_PER_SCOPE,
            max_job_bytes: 64 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Scheduled,
    Queued,
    Complete,
    Cancelled,
    Rejected,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    pub schedule: Schedule,
    /// Zero-based ordinal of the live occurrence or, for a completed job, its last run.
    pub occurrence: u64,
    pub phase: Phase,
    /// Separate from the immutable submitted spec, so resubmission stays idempotent.
    pub next_due_at_ms: u64,
    pub last_error: Option<String>,
}

impl Job {
    pub(crate) fn scheduled(schedule: &Schedule) -> Self {
        Self {
            schedule: schedule.clone(),
            occurrence: 0,
            phase: Phase::Scheduled,
            next_due_at_ms: schedule.due_at_ms,
            last_error: None,
        }
    }

    fn progress(&self) -> JobProgress<'_> {
        JobProgress {
            initial_due_at_ms: self.schedule.due_at_ms,
            recurrence: &self.schedule.recurrence,
            occurrence: self.occurrence,
            phase: self.phase,
            next_due_at_ms: self.next_due_at_ms,
            last_error: self.last_error.as_deref(),
        }
    }

    fn completed_count(&self) -> Result<u64, StoreError> {
        self.progress().completed_count()
    }

    fn reject(&mut self, reason: &'static str) {
        self.phase = Phase::Rejected;
        self.last_error = Some(reason.into());
    }

    fn due(&self, now: u64) -> bool {
        self.phase == Phase::Scheduled && self.next_due_at_ms <= now
    }
}

struct JobProgress<'a> {
    initial_due_at_ms: u64,
    recurrence: &'a Recurrence,
    occurrence: u64,
    phase: Phase,
    next_due_at_ms: u64,
    last_error: Option<&'a str>,
}

impl JobProgress<'_> {
    fn completed_count(&self) -> Result<u64, StoreError> {
        self.occurrence
            .checked_add(u64::from(self.phase == Phase::Complete))
            .ok_or_else(|| StoreError::Corrupt("retained job completion count overflow".into()))
    }

    fn validate(&self) -> Result<JobSummary, StoreError> {
        let valid_deadline = match self.next_due_at_ms.checked_sub(self.initial_due_at_ms) {
            Some(0) => self.occurrence == 0,
            Some(offset) if self.occurrence != 0 => match self.recurrence {
                Recurrence::Once => false,
                Recurrence::FixedRate(interval) => {
                    let interval = interval.get();
                    offset % interval == 0 && offset / interval >= self.occurrence
                }
                Recurrence::Calendar(_) => offset % 1_000 == 0 && offset / 1_000 >= self.occurrence,
            },
            _ => false,
        };
        if !valid_deadline {
            return Err(StoreError::Corrupt("invalid retained job progress".into()));
        }
        if (self.phase == Phase::Rejected) != self.last_error.is_some()
            || self.last_error.is_some_and(str::is_empty)
        {
            return Err(StoreError::Corrupt("invalid retained job rejection".into()));
        }
        if let Recurrence::Calendar(calendar) = self.recurrence
            && !calendar.valid_retained_deadline(self.next_due_at_ms)
        {
            return Err(StoreError::Corrupt(
                "invalid retained calendar recurrence".into(),
            ));
        }
        Ok(JobSummary {
            completed: self.completed_count()?,
            phase: self.phase,
            next_due_at_ms: self.next_due_at_ms,
        })
    }
}

pub(crate) struct JobSummary {
    completed: u64,
    phase: Phase,
    next_due_at_ms: u64,
}

pub(crate) struct RetainedJobs {
    completion_budget: u64,
    queued: usize,
    earliest: Option<u64>,
}

impl RetainedJobs {
    pub(crate) fn new(completion_budget: u64) -> Self {
        Self {
            completion_budget,
            queued: 0,
            earliest: None,
        }
    }

    pub(crate) fn push(&mut self, job: JobSummary) -> Result<(), StoreError> {
        self.completion_budget = self
            .completion_budget
            .checked_sub(job.completed)
            .ok_or_else(|| {
                StoreError::Corrupt(
                    "retained job completions exceed the settled inbox prefix".into(),
                )
            })?;
        match job.phase {
            Phase::Queued => self.queued += 1,
            Phase::Scheduled => {
                let due = job.next_due_at_ms;
                self.earliest = Some(self.earliest.map_or(due, |earliest| earliest.min(due)));
            }
            Phase::Complete | Phase::Cancelled | Phase::Rejected => {}
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> (usize, Option<u64>) {
        (self.queued, self.earliest)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRef {
    pub id: JobId,
    pub token: Uuid,
    pub occurrence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    Scheduled {
        due_at_ms: u64,
    },
    /// Admitted to the inbox without its own active retry delay; it may be
    /// waiting for an earlier event in the scope.
    Queued,
    /// Pending at this source, which cannot run it while a handoff freezes
    /// or retires the scope. This does not mean the job moved.
    HandoffFrozen,
    /// Its own retry cannot be claimed before this Unix millisecond deadline.
    Deferred {
        attempts: u32,
        not_before_ms: u64,
    },
    Running {
        attempt: u32,
    },
    Held {
        attempts: u32,
        error: Option<String>,
    },
    Complete {
        completed: u64,
    },
    Cancelled,
    Rejected {
        error: String,
    },
}

#[derive(Clone)]
pub struct Scheduler {
    inbox: Inbox,
    limits: Limits,
}

impl Scheduler {
    pub fn now_ms(&self) -> u64 {
        self.inbox.now()
    }
    pub fn new(inbox: Inbox, limits: Limits) -> Result<Self, StoreError> {
        validate_limits(&limits)?;
        Ok(Self { inbox, limits })
    }
    /// Install or replace a job. Resubmitting an identical retained revision
    /// is a no-op. New revisions must fit the size and nesting limits for scheduling.
    pub async fn schedule(&self, scope: &Scope, schedule: Schedule) -> Result<(), StoreError> {
        self.inbox
            .mutate_job(
                scope,
                &Mutation::Schedule(schedule),
                &self.limits,
                ExistingJob::Replace,
            )
            .await
            .map(|_| ())
    }

    /// Atomically install a boot-restored job without replacing scheduled,
    /// queued, or completed work. A cancelled or rejected job requires a fresh
    /// revision token to be reinstalled.
    pub async fn ensure(
        &self,
        scope: &Scope,
        schedule: Schedule,
    ) -> Result<EnsureOutcome, StoreError> {
        let installed = self
            .inbox
            .mutate_job(
                scope,
                &Mutation::Schedule(schedule),
                &self.limits,
                ExistingJob::InstallIfInactive,
            )
            .await?;
        Ok(if installed {
            EnsureOutcome::Installed
        } else {
            EnsureOutcome::Unchanged
        })
    }
    pub async fn cancel(&self, scope: &Scope, id: JobId) -> Result<(), StoreError> {
        self.inbox
            .mutate_job(
                scope,
                &Mutation::Cancel(id),
                &self.limits,
                ExistingJob::Replace,
            )
            .await
            .map(|_| ())
    }
    /// Cancel a schedule retained at the source of this completed migration.
    /// Queued input stays available for explicit [`Inbox::discard_retired`]
    /// review. Repeated cancellation is harmless. An unconfirmed or mismatched
    /// handoff conflicts.
    pub async fn cancel_retired(
        &self,
        scope: &Scope,
        handoff: crate::store::OperationId,
        id: JobId,
    ) -> Result<(), StoreError> {
        self.inbox
            .cancel_retired_job(scope, handoff, id, &self.limits)
            .await
    }
    /// Inspect the job and its current inbox occurrence, without advancing it.
    pub async fn status(&self, scope: &Scope, id: &JobId) -> Result<Option<Status>, StoreError> {
        self.inbox
            .inspect_projected(scope, |record| {
                let Some((partition, control)) = record else {
                    return Ok(None);
                };
                let Some(job) = partition.jobs.get(id) else {
                    return Ok(None);
                };
                let status = match job.phase {
                    Phase::Scheduled if control.frozen => Status::HandoffFrozen,
                    Phase::Scheduled => Status::Scheduled {
                        due_at_ms: job.next_due_at_ms,
                    },
                    Phase::Complete => Status::Complete {
                        completed: job.completed_count()?,
                    },
                    Phase::Cancelled => Status::Cancelled,
                    Phase::Rejected => {
                        let error = job.last_error.as_ref().filter(|reason| !reason.is_empty());
                        Status::Rejected {
                            error: error.cloned().ok_or_else(|| {
                                StoreError::Corrupt("rejected job has no reason".into())
                            })?,
                        }
                    }
                    Phase::Queued => {
                        let (index, entry) = partition
                            .queue
                            .iter()
                            .enumerate()
                            .find(|(_, entry)| entry.job.as_ref().is_some_and(|r| matches(job, r)))
                            .ok_or_else(|| {
                                StoreError::Corrupt("queued job has no inbox event".into())
                            })?;
                        if control.frozen {
                            return Ok(Some(Status::HandoffFrozen));
                        }
                        let attempts = if index == 0 {
                            partition.head_attempts
                        } else {
                            0
                        };
                        if entry.status == EntryStatus::Held {
                            let error = entry.last_error.clone();
                            Status::Held { attempts, error }
                        } else {
                            let now = self.inbox.now();
                            if index == 0
                                && partition
                                    .lease
                                    .is_some_and(|lease| lease.expires_at_ms > now)
                            {
                                Status::Running { attempt: attempts }
                            } else if entry.not_before_ms > now {
                                Status::Deferred {
                                    attempts,
                                    not_before_ms: entry.not_before_ms,
                                }
                            } else {
                                Status::Queued
                            }
                        }
                    }
                };
                Ok(Some(status))
            })
            .await
    }

    /// Remove a completed, cancelled or rejected job to reclaim its slot.
    /// Frozen and retired handoff sources retain their job records.
    pub async fn forget(&self, scope: &Scope, id: &JobId) -> Result<(), StoreError> {
        self.inbox.forget_job(scope, id).await
    }
}

pub(crate) fn validate_limits(limits: &Limits) -> Result<(), StoreError> {
    if limits.jobs_per_scope == 0 || limits.max_job_bytes == 0 {
        return Err(StoreError::Invalid(
            "scheduler limits must be positive".into(),
        ));
    }
    Ok(())
}

fn invalid_mutation_id() -> StoreError {
    StoreError::Invalid("invalid or duplicate job mutation ID".into())
}

fn retained_revisions(
    queue: &std::collections::VecDeque<Entry>,
) -> impl Iterator<Item = (&str, &Uuid)> + Clone {
    queue.iter().filter_map(|entry| {
        let queued = entry.job.as_ref()?;
        Some((queued.id.0.as_str(), &queued.token))
    })
}

pub(crate) fn apply(
    partition: &mut Partition,
    changes: &[Mutation],
    limits: &Limits,
) -> Result<(), StoreError> {
    validate_limits(limits)?;
    // A superseded occurrence may still be at the head. An older token
    // cannot be installed again while that occurrence can be found there.
    let mut queued = retained_revisions(&partition.queue).peekable();
    let mut seen = BTreeSet::new();
    let check_duplicates = changes.len() > 1;
    let mut probed = false;
    let mut retained = None;
    for change in changes {
        let id = change.id();
        if !id.valid() || (check_duplicates && !seen.insert(id)) {
            return Err(invalid_mutation_id());
        }
        let plan =
            change.prepare_inner(&partition.jobs, limits, ExistingJob::Replace, |revision| {
                if let Some(retained) = &retained {
                    HashSet::contains(retained, &revision)
                } else if queued.peek().is_none() {
                    false
                } else if probed {
                    retained
                        .insert(queued.by_ref().collect::<HashSet<_>>())
                        .contains(&revision)
                } else {
                    // A lone probe needs no index. Keep the first occurrence
                    // rather than revisiting the ordinary event prefix.
                    probed = true;
                    queued.clone().any(|queued| queued == revision)
                }
            })?;
        if let Some(plan) = plan {
            plan.apply_jobs(&mut partition.jobs);
        }
    }
    Ok(())
}

fn valid_job_name(name: &str) -> bool {
    (1..=128).contains(&name.len())
}

fn matches(job: &Job, reference: &JobRef) -> bool {
    job.schedule.id == reference.id
        && job.schedule.token == reference.token
        && job.occurrence == reference.occurrence
}

fn with_occurrence_parts<T>(
    id: &JobId,
    token: Uuid,
    occurrence: u64,
    sequence: u64,
    use_parts: impl FnOnce([&str; 8]) -> T,
) -> T {
    let mut uuid = Uuid::encode_buffer();
    let mut occurrence_digits = NumBuffer::new();
    let mut sequence_digits = NumBuffer::new();
    use_parts([
        EVENT_ID_PREFIX,
        &id.0,
        ":",
        token.hyphenated().encode_lower(&mut uuid),
        ":",
        occurrence.format_into(&mut occurrence_digits),
        ":",
        sequence.format_into(&mut sequence_digits),
    ])
}

fn occurrence_id(
    id: &JobId,
    token: Uuid,
    occurrence: u64,
    sequence: u64,
    mut buffer: String,
) -> EventId {
    with_occurrence_parts(id, token, occurrence, sequence, |parts| {
        buffer.reserve(parts.iter().map(|part| part.len()).sum());
        buffer.extend(parts);
    });
    EventId(buffer)
}

fn occurrence_envelope(
    scope: Scope,
    id: EventId,
    received_at_ms: u64,
    name: String,
    payload: Arc<serde_json::Value>,
) -> Envelope {
    Envelope {
        message_metadata: None,
        id,
        scope,
        actor: None,
        actor_language_code: None,
        received_at_ms,
        event: Event::Internal { name, payload },
        raw: None,
    }
}

/// Validate retained jobs and derive their queued count and next deadline.
pub(crate) fn validate_jobs(
    jobs: &BTreeMap<JobId, Job>,
    completion_budget: u64,
) -> Result<(usize, Option<u64>), StoreError> {
    let mut retained = RetainedJobs::new(completion_budget);
    for (id, job) in jobs {
        if id != &job.schedule.id {
            return Err(StoreError::Corrupt(
                "job ID does not match its map key".into(),
            ));
        }
        validate_retained_identity(&id.0, &job.schedule.name, job.schedule.token)?;
        let summary = job.progress().validate()?;
        if !internal_payload_fits(&job.schedule.payload) {
            return Err(StoreError::Corrupt(
                "retained schedule payload exceeds record nesting limit".into(),
            ));
        }
        retained.push(summary)?;
    }
    Ok(retained.finish())
}

#[derive(Clone, Copy)]
pub(crate) struct Occurrence<'a> {
    reference: &'a JobRef,
    name: &'a str,
    payload: QueuePayloadRef<'a>,
    received_at_ms: u64,
}

fn invalid_occurrence() -> StoreError {
    StoreError::Corrupt("invalid scheduled inbox occurrence".into())
}

impl<'a> Occurrence<'a> {
    pub(crate) fn new(
        reference: &'a JobRef,
        sequence: u64,
        envelope: QueueEventRef<'a>,
    ) -> Result<Self, StoreError> {
        let Some((name, payload)) = envelope.internal else {
            return Err(invalid_occurrence());
        };
        if !reference.id.valid()
            || reference.token.is_nil()
            || reference.occurrence > sequence
            || !valid_job_name(name)
            || envelope.actor.is_some()
            || envelope.has_extra_metadata
            || !with_occurrence_parts(
                &reference.id,
                reference.token,
                reference.occurrence,
                sequence,
                |parts| {
                    parts
                        .into_iter()
                        .try_fold(envelope.id.0.as_str(), |rest, part| rest.strip_prefix(part))
                        .is_some_and(str::is_empty)
                },
            )
        {
            return Err(invalid_occurrence());
        }
        Ok(Self {
            reference,
            name,
            payload,
            received_at_ms: envelope.received_at_ms,
        })
    }

    pub(crate) fn same_revision(self, id: &str, token: Uuid) -> bool {
        self.reference.id.0 == id && self.reference.token == token
    }

    pub(crate) fn payload(self) -> QueuePayloadRef<'a> {
        self.payload
    }

    fn validate_job(
        self,
        phase: Phase,
        occurrence: u64,
        name: &str,
        due: u64,
    ) -> Result<bool, StoreError> {
        // Cancellation can leave an occurrence in the queue. Completion
        // removes it before any later tick of this revision can exist.
        if !matches!(phase, Phase::Queued | Phase::Cancelled)
            || self.reference.occurrence != occurrence
            || self.name != name
            || self.received_at_ms < due
        {
            return Err(invalid_occurrence());
        }
        Ok(phase == Phase::Queued)
    }

    pub(crate) fn detached(self) -> Result<bool, StoreError> {
        if !self.payload.fits_record() {
            return Err(StoreError::Corrupt(
                "detached occurrence payload exceeds record nesting limit".into(),
            ));
        }
        Ok(false)
    }
}

/// Validate durable event identity and compare the body only if its revision remains.
pub(crate) fn validate_occurrence(
    jobs: &BTreeMap<JobId, Job>,
    reference: &JobRef,
    sequence: u64,
    envelope: QueueEventRef<'_>,
) -> Result<bool, StoreError> {
    let occurrence = Occurrence::new(reference, sequence, envelope)?;
    let Some(job) = jobs
        .get(&reference.id)
        .filter(|job| occurrence.same_revision(&job.schedule.id.0, job.schedule.token))
    else {
        return occurrence.detached();
    };
    let active = occurrence.validate_job(
        job.phase,
        job.occurrence,
        &job.schedule.name,
        job.next_due_at_ms,
    )?;
    let equal = match occurrence.payload() {
        QueuePayloadRef::Value(value) => json_values_equal(value, &job.schedule.payload),
        #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
        QueuePayloadRef::Wire(wire) => wire.matches_value(&job.schedule.payload),
    };
    if !equal {
        return Err(invalid_occurrence());
    }
    Ok(active)
}

pub(crate) fn entry_active(jobs: &BTreeMap<JobId, Job>, entry: &Entry) -> bool {
    entry.job.as_ref().is_none_or(|reference| {
        jobs.get(&reference.id)
            .is_some_and(|job| job.phase == Phase::Queued && matches(job, reference))
    })
}

pub(crate) fn next_scheduled_at(jobs: &BTreeMap<JobId, Job>) -> Option<u64> {
    jobs.values()
        .filter(|job| job.phase == Phase::Scheduled)
        .map(|job| job.next_due_at_ms)
        .min()
}

fn has_due_job(jobs: &BTreeMap<JobId, Job>, now: u64) -> bool {
    jobs.values().any(|job| job.due(now))
}

fn head_leased(lease: Option<Lease>, now: u64) -> bool {
    lease.is_some_and(|lease| lease.expires_at_ms > now)
}

/// Whether pruning would remove at least `needed` entries, without copying
/// the partition or inspecting event bodies.
pub(crate) fn can_reclaim(partition: InboxView<'_>, now: u64, needed: usize) -> bool {
    partition
        .queue
        .iter()
        .skip(usize::from(head_leased(partition.lease, now)))
        .filter(|entry| !entry_active(partition.jobs, entry))
        .take(needed)
        .count()
        == needed
}

pub(crate) fn can_prune_head(partition: InboxView<'_>, now: u64) -> bool {
    !head_leased(partition.lease, now)
        && partition
            .queue
            .front()
            .is_some_and(|entry| !entry_active(partition.jobs, entry))
}

pub(crate) fn needs_maintenance(
    partition: InboxView<'_>,
    now: u64,
    capacity: usize,
    next_schedule_at: Option<u64>,
) -> bool {
    can_prune_head(partition, now)
        || (next_schedule_at.is_some_and(|at| at <= now)
            && (partition.next_sequence == u64::MAX
                || partition.queue.len() < capacity
                || (partition.queue.len() > 1 && can_reclaim(partition, now, 1))))
}

/// Remove only obsolete entries that currently prevent head execution. The
/// caller must have checked that the scope is not frozen.
pub(crate) fn prune_inactive_head(partition: &mut Partition, now: u64) -> bool {
    if head_leased(partition.lease, now) {
        return false;
    }
    let original_len = partition.queue.len();
    while partition
        .queue
        .front()
        .is_some_and(|entry| !entry_active(&partition.jobs, entry))
    {
        partition.pop_head();
    }
    partition.queue.len() != original_len
}

/// Drop superseded or cancelled occurrences, except a head still owned by a
/// worker. The caller must have checked that the scope is not frozen.
pub(crate) fn prune_inactive(partition: &mut Partition, now: u64) -> bool {
    let busy = head_leased(partition.lease, now);
    // A running event is cancelled cooperatively on its next lease renewal.
    let mut first = true;
    let original_len = partition.queue.len();
    let mut front_removed = false;
    partition.queue.retain(|entry| {
        let at_head = std::mem::take(&mut first);
        let keep = (at_head && busy) || entry_active(&partition.jobs, entry);
        front_removed |= at_head && !keep;
        keep
    });
    if front_removed {
        partition.lease = None;
        partition.head_attempts = 0;
    }
    original_len != partition.queue.len()
}

/// Return whether maintenance changed the partition and how many due jobs it
/// considered for promotion. Pruning does not consume the promotion cap.
pub(crate) fn maintain(
    partition: &mut Partition,
    scope: &Scope,
    now: u64,
    capacity: usize,
    promotion_cap: usize,
    max_event_bytes: usize,
) -> (bool, usize) {
    if partition.next_sequence == u64::MAX {
        let pruned = prune_inactive_head(partition, now);
        return (reject_due_without_sequence(partition, now) || pruned, 0);
    }
    let pruned = match partition.queue.len() {
        0 => false,
        // There are no followers to reclaim. Only look for due jobs if
        // the head can be removed or the inbox already has room.
        1 => prune_inactive_head(partition, now),
        _ if has_due_job(&partition.jobs, now) => prune_inactive(partition, now),
        _ => return (prune_inactive_head(partition, now), 0),
    };
    let sequence_room = usize::try_from(u64::MAX - partition.next_sequence).unwrap_or(usize::MAX);
    let room = capacity
        .saturating_sub(partition.queue.len())
        .min(sequence_room);
    if room == 0 {
        return (pruned, 0);
    }
    let processed = promote_due(partition, scope, now, room, promotion_cap, max_event_bytes);
    if partition.next_sequence == u64::MAX {
        reject_due_without_sequence(partition, now);
    }
    (pruned || processed != 0, processed)
}

fn reject_due_without_sequence(partition: &mut Partition, now: u64) -> bool {
    let mut changed = false;
    // Exhaustion is independent of queue capacity. No candidate can be
    // admitted, so rejection does not need ordering or payload inspection.
    for job in partition.jobs.values_mut().filter(|job| job.due(now)) {
        job.reject("inbox event sequence exhausted");
        changed = true;
    }
    changed
}

fn promote_due(
    partition: &mut Partition,
    scope: &Scope,
    now: u64,
    mut room: usize,
    cap: usize,
    max_event_bytes: usize,
) -> usize {
    let mut rejected_parts = None;
    let selection_room = room.min(cap);
    let mut processed = 0;
    let mut process = |DueJob(id, job): DueJob<'_>| {
        processed += 1;
        // The caller has capped room to the remaining sequence space.
        let sequence = partition.next_sequence;
        let (event_scope, buffer) = rejected_parts
            .take()
            .unwrap_or_else(|| (scope.clone(), String::new()));
        let mut envelope = occurrence_envelope(
            event_scope,
            occurrence_id(id, job.schedule.token, job.occurrence, sequence, buffer),
            now,
            // Size the actual wire shape without cloning a payload we may reject.
            std::mem::take(&mut job.schedule.name),
            Arc::clone(&job.schedule.payload),
        );
        let size = inbox_event_size(&envelope, max_event_bytes);
        let Event::Internal { name, .. } = &mut envelope.event else {
            unreachable!("constructed an internal job event");
        };

        if let Err(error) = size {
            job.schedule.name = std::mem::take(name);
            // Consecutive rejections need neither another scope clone nor
            // another ID allocation when the existing buffer has room.
            envelope.id.0.clear();
            rejected_parts = Some((envelope.scope, envelope.id.0));
            job.reject(match error {
                PayloadSizeError::TooLarge => "scheduled event exceeds inbox size bound",
                PayloadSizeError::TooDeep => "scheduled event exceeds inbox nesting limit",
                PayloadSizeError::Encoding => "could not serialize scheduled event",
            });
            return processed == cap;
        }
        // Admitted occurrences share the immutable body with their schedule.
        job.schedule.name.clone_from(name);
        partition.next_sequence = sequence + 1;
        partition.queue.push_back(Entry::pending(
            sequence,
            envelope,
            Some(JobRef {
                id: id.clone(),
                token: job.schedule.token,
                occurrence: job.occurrence,
            }),
        ));
        job.phase = Phase::Queued;
        room -= 1;
        room == 0 || processed == cap
    };

    let mut jobs = DueJob::eligible(&mut partition.jobs, now);
    let Some(first) = jobs.next() else {
        return 0;
    };
    let Some(second) = jobs.next() else {
        process(first);
        return processed;
    };
    let Some(third) = jobs.next() else {
        let (earlier, later) = DueJob::in_order(first, second);
        if !process(earlier) {
            process(later);
        }
        return processed;
    };
    if selection_room == 1 {
        // Keep a runner-up without allocating: one rejection need not
        // rescan the map. Candidates arrive in ID order, so ties stay put.
        let (mut first, mut second) = DueJob::in_order(first, second);
        for job in std::iter::once(third).chain(jobs) {
            let deadline = job.1.next_due_at_ms;
            if deadline < second.1.next_due_at_ms {
                if deadline < first.1.next_due_at_ms {
                    second = std::mem::replace(&mut first, job);
                } else {
                    second = job;
                }
            }
        }
        if process(first) || process(second) {
            return processed;
        }
    } else {
        // Keep one spare, as with a single free slot, so the first rejection
        // doesn't require another scan. Select in chunks to bound scratch space
        // by the available slots without a heap comparison per row.
        let selection_len = selection_room.saturating_add(1);
        let trim_at = selection_len.saturating_add(selection_room);
        let mut due = Vec::new();
        let mut cutoff = None;
        for job in [first, second, third].into_iter().chain(jobs) {
            if cutoff.is_some_and(|cutoff| job.key() >= cutoff) {
                continue;
            }
            due.push(job);
            if due.len() == trim_at {
                cutoff = Some(keep_earliest(&mut due, selection_len));
            }
        }
        let deferred = cutoff.is_some() || due.len() > selection_len;
        if due.len() > selection_len {
            keep_earliest(&mut due, selection_len);
        }
        due.sort_unstable_by(|a, b| b.cmp(a));
        for job in due {
            if process(job) {
                return processed;
            }
        }
        if !deferred {
            return processed;
        }
    }
    // Heapify the remaining due jobs once, even if many are rejected.
    let mut remaining: BinaryHeap<_> = DueJob::eligible(&mut partition.jobs, now).collect();
    while let Some(job) = remaining.pop() {
        if process(job) {
            break;
        }
    }
    processed
}

fn keep_earliest<'a>(due: &mut Vec<DueJob<'a>>, count: usize) -> (u64, &'a JobId) {
    let (_, excluded, _) = due.select_nth_unstable_by(count, |a, b| b.cmp(a));
    let cutoff = excluded.key();
    due.truncate(count);
    cutoff
}

struct DueJob<'a>(&'a JobId, &'a mut Job);

impl<'a> DueJob<'a> {
    fn eligible(jobs: &'a mut BTreeMap<JobId, Job>, now: u64) -> impl Iterator<Item = Self> {
        jobs.iter_mut()
            .filter_map(move |(id, job)| job.due(now).then_some(Self(id, job)))
    }

    fn in_order(first: Self, second: Self) -> (Self, Self) {
        if first >= second {
            (first, second)
        } else {
            (second, first)
        }
    }

    fn key(&self) -> (u64, &'a JobId) {
        (self.1.next_due_at_ms, self.0)
    }
}

impl Ord for DueJob<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        // BinaryHeap pops greatest first; reverse the deadline and ID order.
        other.key().cmp(&self.key())
    }
}

impl PartialOrd for DueJob<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for DueJob<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for DueJob<'_> {}

pub(crate) fn prepare_finish<'a>(
    jobs: &'a mut BTreeMap<JobId, Job>,
    entry: &Entry,
    outcome: ReceiptOutcome,
    now: u64,
) -> Result<Option<PreparedFinish<'a>>, StoreError> {
    let Some(reference) = &entry.job else {
        return Ok(None);
    };
    let Some(job) = jobs
        .get_mut(&reference.id)
        .filter(|j| matches(j, reference) && j.phase == Phase::Queued)
    else {
        return Ok(None);
    };
    if outcome == ReceiptOutcome::Discarded {
        return Ok(Some(PreparedFinish {
            job,
            progress: None,
        }));
    }
    let progress = job
        .progress()
        .completed_at(entry.envelope.received_at_ms, now)?;
    Ok(Some(PreparedFinish {
        job,
        progress: Some(progress),
    }))
}

pub(crate) struct PreparedFinish<'a> {
    job: &'a mut Job,
    progress: Option<CompletionProgress>,
}

enum CompletionProgress {
    Complete,
    Scheduled { due: u64, occurrence: u64 },
}

impl JobProgress<'_> {
    fn completed_at(
        &self,
        received_at_ms: u64,
        now: u64,
    ) -> Result<CompletionProgress, StoreError> {
        let occurrence = self
            .occurrence
            .checked_add(1)
            .ok_or_else(|| StoreError::Invalid("job completion count exhausted".into()))?;
        // The completing worker's clock may be behind the promoting worker.
        let floor = now.max(received_at_ms).max(self.next_due_at_ms);
        let next = match self.recurrence {
            Recurrence::Once => None,
            Recurrence::FixedRate(every) => {
                let interval = every.get();
                let offset = (floor - self.next_due_at_ms) % interval;
                floor.checked_add(interval - offset)
            }
            Recurrence::Calendar(calendar) => floor
                .checked_add(1)
                .and_then(|floor| calendar.next_at_or_after(floor)),
        };
        Ok(next.map_or(CompletionProgress::Complete, |due| {
            CompletionProgress::Scheduled { due, occurrence }
        }))
    }
}

impl PreparedFinish<'_> {
    pub(crate) fn next_due_at(&self) -> Option<u64> {
        match self.progress {
            Some(CompletionProgress::Scheduled { due, .. }) => Some(due),
            Some(CompletionProgress::Complete) | None => None,
        }
    }

    pub(crate) fn apply(self) {
        self.job.phase = match self.progress {
            None => Phase::Cancelled,
            Some(CompletionProgress::Complete) => Phase::Complete,
            Some(CompletionProgress::Scheduled { due, occurrence }) => {
                self.job.next_due_at_ms = due;
                self.job.occurrence = occurrence;
                Phase::Scheduled
            }
        };
    }
}
