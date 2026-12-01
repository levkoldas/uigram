//! Durable, ordered, bounded queues sharing the application's atomic store.
//! Queue writes preserve render state and its independent revision and lease.
mod receipts;
#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(crate) use receipts::ReceiptBuilder;
pub use receipts::ReceiptLog;
pub mod retired;

use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    fmt,
    num::NonZeroU64,
    sync::Arc,
    time::Duration,
};

use serde::{Deserialize, Serialize};
use tokio::{sync::Notify, time::Instant};
use uuid::Uuid;

use crate::{
    event::{Envelope, Event, EventId, EventKind, Priority},
    model::{Scope, UserId},
    rate::Deadline,
    store::{
        BatchSize, InboxControl, InboxProposal, InboxRow, InboxView, Lease, LeaseToken,
        OperationId, PayloadSizeError, ReadyCursor, Record, RecordChange, RecordControl,
        Repository, StorageBudget, Store, StoreError, WriteDeadline, inbox_event_size,
        internal_payload_fits, validate_page,
    },
    time::Clock,
};

#[derive(Debug, Clone)]
pub struct InboxConfig {
    /// Maximum ordinary queue depth. An authenticated Stop for the unstopped
    /// head draft can use one additional slot, without skipping FIFO order.
    pub capacity_per_scope: usize,
    /// Compact event bytes, including its scope and exact retained wire bytes.
    pub max_event_bytes: usize,
    pub receipt_capacity: usize,
    /// Positive receipt age limit, rounded up to the stored millisecond precision.
    pub receipt_retention: Duration,
    /// Per storage operation. Must be nonzero and representable as a timer deadline.
    pub io_timeout: Duration,
}

impl Default for InboxConfig {
    fn default() -> Self {
        Self {
            capacity_per_scope: 128,
            max_event_bytes: 256 * 1024,
            receipt_capacity: 4096,
            receipt_retention: Duration::from_secs(24 * 3600),
            io_timeout: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryStatus {
    Ready,
    /// Keeps its original position and payload until explicitly retried/discarded.
    Held,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub sequence: u64,
    pub envelope: Arc<Envelope>,
    pub status: EntryStatus,
    pub not_before_ms: u64,
    pub last_error: Option<String>,
    #[serde(default)]
    pub job: Option<crate::scheduler::JobRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) draft: Option<crate::draft::Attempt>,
    /// Latest committed frame for this occurrence, whether or not delivered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) stream_frame: Option<crate::streaming::Checkpoint>,
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    #[serde(skip)]
    pub(crate) origin: Option<Arc<DurableEntryOrigin>>,
}

/// A validated durable row fingerprint is reusable only while both the row
/// key and its immutable payload are unchanged.
#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
#[derive(Debug)]
pub(crate) struct DurableEntryOrigin {
    pub(crate) sequence: u64,
    pub(crate) envelope: std::sync::Weak<Envelope>,
    pub(crate) job: Option<crate::scheduler::JobRef>,
    pub(crate) bytes: usize,
    pub(crate) digest: [u8; 32],
}

impl Entry {
    pub(crate) fn pending(
        sequence: u64,
        envelope: Envelope,
        job: Option<crate::scheduler::JobRef>,
    ) -> Self {
        Self {
            sequence,
            envelope: Arc::new(envelope),
            status: EntryStatus::Ready,
            not_before_ms: 0,
            last_error: None,
            job,
            draft: None,
            stream_frame: None,
            #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
            origin: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReceiptOutcome {
    Completed,
    Discarded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub id: EventId,
    /// Monotonic sequence assigned to this occurrence at admission.
    pub sequence: u64,
    pub finished_at_ms: u64,
    pub outcome: ReceiptOutcome,
}

/// Authenticated private-chat stop request retained after its event is handled.
/// Bounded by the same count and retention horizon as inbox receipts.
/// Matching unfinished events retain their own cancellation flag before pruning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftStop {
    pub draft_id: i64,
    pub received_at_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Partition {
    pub next_sequence: u64,
    pub fence: u64,
    pub lease: Option<Lease>,
    /// Attempts spent on the current FIFO head. Zero when the queue is empty.
    pub head_attempts: u32,
    pub queue: VecDeque<Entry>,
    pub receipts: ReceiptLog,
    #[serde(deserialize_with = "crate::codec::deserialize_unique_map")]
    pub jobs: BTreeMap<crate::scheduler::JobId, crate::scheduler::Job>,
    pub draft_stops: VecDeque<DraftStop>,
}

/// The exact held occurrence from an inspected partition.
#[derive(Clone, Copy)]
pub struct HeldHead<'a> {
    entry: &'a Entry,
    fence: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldResolution {
    Retry,
    Discard,
}

/// When a failed inbox event may be attempted again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetrySchedule {
    /// Back off from the start of failure settlement, not from each CAS retry.
    After(Duration),
    /// Reuse an absolute deadline already determined by a server or the application.
    At(Deadline),
}

fn authenticated_draft_stop(envelope: &Envelope) -> Option<i64> {
    let crate::event::Event::GenerationStopped { draft_id } = envelope.event else {
        return None;
    };
    let user = crate::draft::recipient(&envelope.scope.target)?;
    (draft_id != 0
        && envelope.actor == Some(user)
        && envelope.scope.owner.is_none_or(|owner| owner == user))
    .then_some(draft_id)
}

impl Partition {
    /// Remove the FIFO head and clear its lease and attempt count.
    pub fn pop_head(&mut self) -> Option<Entry> {
        let entry = self.queue.pop_front()?;
        self.lease = None;
        self.head_attempts = 0;
        Some(entry)
    }

    /// Capture the identity and attempt fence of the inspected held head.
    pub fn held_head(&self) -> Option<HeldHead<'_>> {
        let entry = self
            .queue
            .front()
            .filter(|e| e.status == EntryStatus::Held)?;
        Some(HeldHead {
            entry,
            fence: self.fence,
        })
    }
}

impl InboxView<'_> {
    pub(crate) fn draft_stopped(&self, scope: &Scope, id: std::num::NonZeroI64) -> bool {
        let stopped_at_head = self.queue.front().is_some_and(|entry| {
            entry.envelope.scope == *scope
                && entry
                    .draft
                    .is_some_and(|draft| draft.stopped && draft.id == id)
        });
        stopped_at_head
            || self
                .draft_stops
                .iter()
                .any(|stop| stop.draft_id == id.get())
            || self.queue.iter().any(|entry| {
                // Queued Stop still counts after eviction from the receipt index.
                entry.envelope.scope == *scope
                    && authenticated_draft_stop(&entry.envelope) == Some(id.get())
            })
    }

    pub(crate) fn validate(&self, scope: &Scope) -> Result<(Option<u64>, u64), StoreError> {
        let (settled_prefix, queued_job_count, active_jobs) = QueueValidation {
            next_sequence: self.next_sequence,
            fence: self.fence,
            lease: self.lease,
            head_attempts: self.head_attempts,
            last_receipt_sequence: self.receipts.back().map(|receipt| receipt.sequence),
        }
        .validate(
            scope,
            self.queue.iter().map(QueueEntryRef::from),
            self.draft_stops.iter().map(|stop| stop.draft_id),
            |_, entry, reference| {
                crate::scheduler::validate_occurrence(
                    self.jobs,
                    reference,
                    entry.sequence,
                    entry.event,
                )
            },
            || Ok(()),
        )?;
        let (expected_jobs, next_schedule_at) =
            crate::scheduler::validate_jobs(self.jobs, settled_prefix)?;
        if expected_jobs != active_jobs {
            return Err(StoreError::Corrupt("queued job has no inbox event".into()));
        }
        Ok((next_schedule_at, queued_job_count))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum QueuePayloadRef<'a> {
    Value(&'a serde_json::Value),
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    Wire(crate::codec::binary::CheckedJson<'a>),
}

impl QueuePayloadRef<'_> {
    pub(crate) fn fits_record(self) -> bool {
        match self {
            Self::Value(value) => internal_payload_fits(value),
            // This projection is constructed with the record's payload limit.
            #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
            Self::Wire(_) => true,
        }
    }
}

/// Only the envelope fields used to validate a queued event or occurrence.
#[derive(Clone, Copy)]
pub(crate) struct QueueEventRef<'a> {
    pub(crate) id: &'a EventId,
    pub(crate) actor: Option<UserId>,
    pub(crate) received_at_ms: u64,
    pub(crate) priority: Priority,
    pub(crate) internal: Option<(&'a str, QueuePayloadRef<'a>)>,
    pub(crate) has_extra_metadata: bool,
}

impl<'a> From<&'a Envelope> for QueueEventRef<'a> {
    fn from(envelope: &'a Envelope) -> Self {
        let internal = match &envelope.event {
            Event::Internal { name, payload } => {
                Some((name.as_str(), QueuePayloadRef::Value(payload)))
            }
            _ => None,
        };
        Self {
            id: &envelope.id,
            actor: envelope.actor,
            received_at_ms: envelope.received_at_ms,
            priority: envelope.event.priority(),
            internal,
            has_extra_metadata: envelope.actor_language_code.is_some()
                || envelope.message_metadata.is_some()
                || envelope.raw.is_some(),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct QueueEntryRef<'a> {
    pub(crate) scope: &'a Scope,
    pub(crate) sequence: u64,
    pub(crate) event: QueueEventRef<'a>,
    pub(crate) job: Option<&'a crate::scheduler::JobRef>,
    pub(crate) ready: bool,
    pub(crate) not_before_ms: u64,
    pub(crate) has_error: bool,
    pub(crate) has_draft: bool,
    pub(crate) stream_frame: Option<&'a crate::streaming::Checkpoint>,
}

impl<'a> From<&'a Entry> for QueueEntryRef<'a> {
    fn from(entry: &'a Entry) -> Self {
        Self {
            scope: &entry.envelope.scope,
            sequence: entry.sequence,
            event: entry.envelope.as_ref().into(),
            job: entry.job.as_ref(),
            ready: entry.status == EntryStatus::Ready,
            not_before_ms: entry.not_before_ms,
            has_error: entry.last_error.is_some(),
            has_draft: entry.draft.is_some(),
            stream_frame: entry.stream_frame.as_ref(),
        }
    }
}

/// Shared FIFO invariants for a whole inbox or the decoded settlement prefix.
pub(crate) struct QueueValidation {
    pub(crate) next_sequence: u64,
    pub(crate) fence: u64,
    pub(crate) lease: Option<Lease>,
    pub(crate) head_attempts: u32,
    pub(crate) last_receipt_sequence: Option<u64>,
}

impl QueueValidation {
    pub(crate) fn validate<'a>(
        self,
        scope: &Scope,
        queue: impl Iterator<Item = QueueEntryRef<'a>>,
        draft_stop_ids: impl ExactSizeIterator<Item = i64>,
        mut occurrence: impl FnMut(
            usize,
            QueueEntryRef<'a>,
            &'a crate::scheduler::JobRef,
        ) -> Result<bool, StoreError>,
        check_work: impl Fn() -> Result<(), StoreError>,
    ) -> Result<(u64, u64, usize), StoreError> {
        let mut queue = queue.enumerate().peekable();
        let head = queue.peek().map(|&(_, entry)| entry);
        let stop_count = draft_stop_ids.len();
        if stop_count != 0 || head.is_some_and(|entry| entry.has_draft) {
            if crate::draft::recipient(&scope.target)
                .is_none_or(|user| scope.owner.is_some_and(|owner| owner != user))
            {
                return Err(StoreError::Corrupt(
                    "draft metadata is outside its private route".into(),
                ));
            }
            if stop_count as u64 > self.next_sequence {
                return Err(StoreError::Corrupt(
                    "draft stop count exceeds inbox history".into(),
                ));
            }
            let mut unique = HashSet::new();
            for (index, id) in draft_stop_ids.enumerate() {
                if index.is_multiple_of(1024) {
                    check_work()?;
                }
                if id == 0 || stop_count > 1 && !unique.insert(id) {
                    return Err(StoreError::Corrupt(
                        "invalid or duplicate draft stop identity".into(),
                    ));
                }
            }
        }
        if head.is_none() && self.head_attempts != 0 {
            return Err(StoreError::Corrupt(
                "empty inbox has a head attempt count".into(),
            ));
        }
        if self.lease.is_some_and(|lease| {
            !lease.matches_fence(self.fence)
                || self.head_attempts == 0
                || head.is_none_or(|entry| !entry.ready)
        }) {
            return Err(StoreError::Corrupt(
                "inbox lease does not match its claimed head".into(),
            ));
        }
        // Only a previously appended head can produce a receipt. Pruning or
        // removed jobs leave gaps, but never reorder or reuse a sequence.
        let mut floor = match self.last_receipt_sequence {
            Some(sequence) if sequence < self.next_sequence => sequence + 1,
            Some(_) => {
                return Err(StoreError::Corrupt(
                    "receipt exceeds the inbox sequence".into(),
                ));
            }
            None => 0,
        };
        let mut advance = |sequence| {
            if sequence < floor || sequence >= self.next_sequence {
                return Err(StoreError::Corrupt(
                    "invalid inbox occurrence sequence".into(),
                ));
            }
            floor = sequence + 1;
            Ok(())
        };
        #[derive(PartialEq, Eq, Hash)]
        enum Identity<'a> {
            Event(&'a EventId),
            Job(&'a str, Uuid),
        }
        // Keep the first identity inline and don't insert the final one.
        // An inbox with at most two entries never allocates a set.
        let mut first = None;
        let mut other: Option<HashSet<Identity<'_>>> = None;
        let mut queued_job_count = 0;
        let mut active_jobs = 0;
        while let Some((index, entry)) = queue.next() {
            if entry.scope != scope {
                return Err(StoreError::Corrupt(
                    "inbox event belongs to a different scope record".into(),
                ));
            }
            if index != 0 && entry.has_draft {
                return Err(StoreError::Corrupt(
                    "live draft does not belong to the inbox head".into(),
                ));
            }
            if index != 0 && (!entry.ready || entry.not_before_ms != 0 || entry.has_error) {
                return Err(StoreError::Corrupt(
                    "inbox follower has head-only execution state".into(),
                ));
            }
            if entry
                .stream_frame
                .is_some_and(|frame| index != 0 || !frame.is_valid())
            {
                return Err(StoreError::Corrupt(
                    "invalid inbox stream checkpoint".into(),
                ));
            }
            advance(entry.sequence)?;
            let identity = if let Some(reference) = entry.job {
                queued_job_count += 1;
                active_jobs += usize::from(occurrence(index, entry, reference)?);
                // A cancelled or superseded revision can still have an entry,
                // but never has two occurrences queued at the same time.
                Identity::Job(reference.id.0.as_str(), reference.token)
            } else {
                validate_queued_event(entry.event)?;
                Identity::Event(entry.event.id)
            };
            if let Some(first) = &first {
                let repeated = identity == *first
                    || if queue.peek().is_none() {
                        other.as_ref().is_some_and(|seen| seen.contains(&identity))
                    } else {
                        !other.get_or_insert_with(HashSet::new).insert(identity)
                    };
                if repeated {
                    return Err(StoreError::Corrupt(
                        "duplicate queued inbox identity".into(),
                    ));
                }
            } else {
                first = Some(identity);
            }
        }
        // Every retained completion consumed a distinct sequence before the
        // first still-queued event, even if its receipt has been pruned.
        let settled_prefix = head.map_or(self.next_sequence, |entry| entry.sequence);
        Ok((settled_prefix, queued_job_count, active_jobs))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    Accepted,
    Duplicate,
}

#[derive(Debug, Clone)]
pub struct Claim {
    pub token: LeaseToken,
    pub entry: Entry,
    /// One-based attempt number granted by this claim.
    pub attempt: u32,
}

pub(crate) enum ClaimOutcome<T> {
    Unavailable {
        scan_jobs: bool,
        wake_at: Option<u64>,
    },
    Claimed(T),
    AttemptLimit {
        sequence: u64,
        kind: EventKind,
        attempts: u32,
        follow_up: FollowUp,
    },
}

#[derive(Debug)]
pub(crate) enum FollowUp {
    Known(ScopeWork),
    Refresh,
}

#[derive(Debug)]
pub(crate) struct FailureSettlement {
    pub(crate) retry_scheduled: bool,
    pub(crate) follow_up: FollowUp,
}

/// Bind an application commit to the runtime claim that authorized its input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventFence {
    pub token: LeaseToken,
    pub sequence: u64,
}

impl Claim {
    pub fn fence(&self) -> EventFence {
        EventFence {
            token: self.token,
            sequence: self.entry.sequence,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Candidate {
    pub scope: Scope,
    pub priority: Priority,
}

/// A position within a traversal with a fixed deadline cutoff and learned batch size.
#[derive(Debug, Clone)]
pub struct DiscoveryCursor {
    cutoff_ms: u64,
    after: ReadyCursor,
    batch_size: BatchSize,
}

pub(crate) struct DiscoveryPage {
    pub(crate) candidates: Vec<Candidate>,
    pub(crate) next: Option<DiscoveryCursor>,
    pub(crate) cutoff_ms: u64,
    /// Earliest future index deadline or transition hidden by a due index key.
    pub(crate) next_transition_ms: Option<u64>,
    /// A record read or maintenance failure kept part of this page unverified.
    pub(crate) record_error: Option<StoreError>,
}

#[derive(Clone)]
pub struct Inbox {
    repository: Repository,
    config: InboxConfig,
    retention: ReceiptRetention,
    clock: Clock,
    changed: Arc<Notify>,
}

#[derive(Clone, Copy)]
pub(crate) struct ReceiptRetention {
    age_ms: Option<NonZeroU64>,
    capacity: usize,
}

impl ReceiptRetention {
    pub(crate) fn for_config(config: &InboxConfig) -> Self {
        Self {
            age_ms: u64::try_from(config.receipt_retention.as_nanos().div_ceil(1_000_000))
                .ok()
                .and_then(NonZeroU64::new),
            capacity: config.receipt_capacity,
        }
    }

    pub(crate) fn cutoff(self, now: u64) -> Option<u64> {
        self.age_ms
            .and_then(|retention| now.checked_sub(retention.get()))
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    pub(crate) fn capacity(self) -> usize {
        self.capacity
    }

    pub(crate) fn prune(
        self,
        receipts: &mut ReceiptLog,
        draft_stops: &mut VecDeque<DraftStop>,
        cutoff: Option<u64>,
    ) {
        receipts.prune(cutoff, self.capacity);
        if let Some(cutoff) = cutoff {
            draft_stops.retain(|stop| stop.received_at_ms > cutoff);
        }
        let excess = draft_stops.len().saturating_sub(self.capacity);
        draft_stops.drain(..excess);
    }
}

impl Receipt {
    pub(crate) fn for_entry(entry: Entry, now: u64, outcome: ReceiptOutcome) -> Self {
        Self {
            id: match Arc::try_unwrap(entry.envelope) {
                Ok(envelope) => envelope.id,
                Err(shared) => shared.id.clone(),
            },
            sequence: entry.sequence,
            finished_at_ms: now,
            outcome,
        }
    }
}

pub(crate) fn record_receipt(
    receipts: &mut ReceiptLog,
    entry: Entry,
    now: u64,
    outcome: ReceiptOutcome,
) -> Result<(), StoreError> {
    receipts.push(Receipt::for_entry(entry, now, outcome))
}

enum Wake {
    OnWrite,
    Silent,
}

enum CasRejection {
    Conflict,
    RecordCapacity,
}

impl CasRejection {
    fn require_conflict(self) -> Result<(), StoreError> {
        match self {
            Self::Conflict => Ok(()),
            Self::RecordCapacity => Err(StoreError::RecordCapacity),
        }
    }
}

#[derive(Clone, Copy)]
enum InboxScope<'a> {
    Queue(&'a Scope),
    Retired(&'a Scope, OperationId),
}

struct PromotionAttempt {
    cap: usize,
    processed: usize,
}

fn valid_event_id(id: &EventId) -> bool {
    (1..=256).contains(&id.0.len())
}

fn valid_event_identity(id: &EventId, actor: Option<UserId>) -> bool {
    valid_event_id(id) && actor.is_none_or(|actor| actor.0 > 0)
}

pub(crate) fn validate_queued_event(envelope: QueueEventRef<'_>) -> Result<(), StoreError> {
    if envelope.id.0.starts_with(crate::scheduler::EVENT_ID_PREFIX) {
        return Err(StoreError::Corrupt(
            "reserved job event has no job reference".into(),
        ));
    }
    if !valid_event_identity(envelope.id, envelope.actor) {
        return Err(StoreError::Corrupt("invalid inbox event identity".into()));
    }
    if let Some((_, payload)) = envelope.internal
        && !payload.fits_record()
    {
        return Err(StoreError::Corrupt(
            "queued internal payload exceeds record nesting limit".into(),
        ));
    }
    Ok(())
}

/// Validate externally submitted envelopes, as opposed to scheduler occurrences.
pub(crate) fn validate_submission(envelope: &Envelope) -> Result<(), StoreError> {
    envelope
        .validate_scope()
        .map_err(|error| StoreError::Invalid(error.to_string()))?;
    if !valid_event_identity(&envelope.id, envelope.actor) {
        return Err(StoreError::Invalid("invalid event identity".into()));
    }
    if envelope.id.0.starts_with(crate::scheduler::EVENT_ID_PREFIX) {
        return Err(StoreError::Invalid("scheduler event ID is reserved".into()));
    }
    Ok(())
}

impl Inbox {
    pub fn new(store: Arc<dyn Store>, config: InboxConfig) -> Result<Self, StoreError> {
        if config.capacity_per_scope == 0
            || config.max_event_bytes == 0
            || config.receipt_capacity == 0
            || config.receipt_retention.is_zero()
        {
            return Err(StoreError::Invalid("inbox bounds must be positive".into()));
        }
        if config.io_timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(config.io_timeout)
                .is_none()
        {
            return Err(StoreError::Invalid(
                "inbox storage timeout must be positive and representable".into(),
            ));
        }
        Ok(Self {
            repository: Repository::new(store),
            retention: ReceiptRetention::for_config(&config),
            config,
            clock: Clock::new(),
            changed: Arc::new(Notify::new()),
        })
    }

    pub fn repository(&self) -> &Repository {
        &self.repository
    }

    pub(crate) fn monitor_write_acknowledgements(&mut self) {
        self.repository.monitor_write_acknowledgements();
    }

    /// Wait for a coalesced in-process change hint. A write can wake discovery
    /// even if its acknowledgement was too late for the submitter.
    pub async fn changed(&self) {
        self.changed.notified().await;
    }

    pub(crate) fn now(&self) -> u64 {
        self.clock.now()
    }

    pub(crate) fn transition_instant(&self, at_ms: u64) -> Option<Instant> {
        self.clock.instant_at_ms(at_ms)
    }

    pub(crate) fn lease_deadline(&self, expires_at_ms: u64) -> Result<Instant, StoreError> {
        self.clock
            .instant_at_ms(expires_at_ms)
            .ok_or_else(|| StoreError::Invalid("inbox lease exceeds timer range".into()))
    }

    pub(crate) fn validate_lease_duration(&self, ttl: Duration) -> Result<(), StoreError> {
        validate_lease_ttl(ttl)?;
        lease_expiry(self.clock.deadline_after_wide(ttl)).map(|_| ())
    }

    fn budget(&self, outer: Option<StorageBudget>) -> Result<StorageBudget, StoreError> {
        Ok(
            StorageBudget::new(self.config.io_timeout, "inbox storage operation timed out")?
                .limit(outer),
        )
    }

    async fn timed<T>(
        &self,
        future: impl std::future::Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        self.budget(None)?.wait(future).await
    }

    async fn load_proposal(
        &self,
        scope: &Scope,
        budget: StorageBudget,
    ) -> Result<Option<InboxProposal>, StoreError> {
        budget
            .wait(self.repository.load_inbox_proposal(scope))
            .await
    }

    fn create_scope<'a>(
        &'a self,
        scope: &'a Scope,
        proposal: &'a mut Partition,
        deadline: Option<WriteDeadline>,
        budget: StorageBudget,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send + 'a {
        // Only the absent-scope path needs a full application Record. Keep
        // its state out of the futures for ordinary claims and settlements.
        Box::pin(async move {
            let record = Record {
                inbox: std::mem::take(proposal),
                ..Record::default()
            };
            let cas = self
                .repository
                .backend()
                .compare_exchange(scope, None, &record, deadline);
            let written = self.repository.acknowledge_cas(Some(budget), cas).await;
            if matches!(written, Ok(false) | Err(StoreError::RecordCapacity)) {
                *proposal = record.inbox;
            }
            written
        })
    }

    async fn transact<T, C>(
        &self,
        source: InboxScope<'_>,
        budget: StorageBudget,
        mut initial: Option<InboxProposal>,
        context: &mut C,
        mut decide: impl FnMut(&mut InboxProposal, &mut C) -> Result<RecordChange<T>, StoreError>,
        mut recover: impl FnMut(Partition, &mut C, CasRejection) -> Result<(), StoreError>,
    ) -> Result<T, StoreError> {
        let backend = self.repository.backend();
        let scope = match source {
            InboxScope::Queue(scope) | InboxScope::Retired(scope, _) => scope,
        };
        for retries_left in (0..64).rev() {
            budget.check()?;
            let prepared = initial.take();
            let speculative = prepared.is_some();
            let row = match prepared {
                Some(row) => Some(row),
                None => match source {
                    InboxScope::Queue(_) => self.load_proposal(scope, budget).await?,
                    InboxScope::Retired(_, handoff) => {
                        let (inbox, _) = budget
                            .wait(backend.load_retired_inbox(scope, handoff))
                            .await?;
                        Some(InboxProposal::Owned(inbox))
                    }
                },
            };
            let expected = row.as_ref().map(InboxProposal::control);
            let mut next = row.unwrap_or_else(|| InboxProposal::Owned(InboxRow::default()));
            let (value, deadline) = match decide(&mut next, context) {
                Err(_) | Ok(RecordChange::ReadOnly(_)) if speculative => continue,
                Ok(RecordChange::ReadOnly(value)) => {
                    budget.check()?;
                    return Ok(value);
                }
                Ok(RecordChange::Write(value)) => (value, None),
                Ok(RecordChange::Fenced(value, deadline)) => (value, Some(deadline)),
                Err(error) => return Err(error),
            };
            budget.check()?;
            let mut next = next.into_partition();
            let written = match expected {
                Some(expected) => {
                    self.repository
                        .write_inbox(scope, expected, &mut next, deadline, budget)
                        .await
                }
                None => self.create_scope(scope, &mut next, deadline, budget).await,
            };
            // Only these definite rejections allow replanning from fresh state.
            // An I/O failure or missed acknowledgement may follow a commit.
            let rejection = match written {
                Ok(true) => return Ok(value),
                Ok(false) => CasRejection::Conflict,
                Err(StoreError::RecordCapacity) if retries_left > 0 => CasRejection::RecordCapacity,
                Err(error) => return Err(error),
            };
            recover(next, context, rejection)?;
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict)
    }

    async fn decide<T>(
        &self,
        source: InboxScope<'_>,
        wake: Wake,
        decide: impl FnMut(&mut InboxProposal) -> Result<RecordChange<T>, StoreError>,
    ) -> Result<T, StoreError> {
        self.decide_in_budget(source, wake, self.budget(None)?, decide)
            .await
    }

    async fn decide_in_budget<T>(
        &self,
        source: InboxScope<'_>,
        wake: Wake,
        budget: StorageBudget,
        mut decide: impl FnMut(&mut InboxProposal) -> Result<RecordChange<T>, StoreError>,
    ) -> Result<T, StoreError> {
        let (value, wrote) = self
            .transact(
                source,
                budget,
                None,
                &mut (),
                |record, ()| {
                    Ok(match decide(record)? {
                        RecordChange::Write(value) => RecordChange::Write((value, true)),
                        RecordChange::Fenced(value, deadline) => {
                            RecordChange::Fenced((value, true), deadline)
                        }
                        RecordChange::ReadOnly(value) => RecordChange::ReadOnly((value, false)),
                    })
                },
                |_, (), rejection| rejection.require_conflict(),
            )
            .await?;
        if wrote && matches!(wake, Wake::OnWrite) {
            self.changed.notify_one();
        }
        budget.check()?;
        Ok(value)
    }

    /// Persist before acknowledging an upstream cursor. Repeated IDs are harmless
    /// while pending or within both the receipt count and time retention limits.
    /// IDs starting with `job:` are reserved for scheduler occurrences.
    pub async fn ingest(&self, envelope: Envelope) -> Result<Admission, StoreError> {
        self.ingest_before(envelope, None, |_| {}).await
    }

    pub(crate) async fn ingest_before(
        &self,
        envelope: Envelope,
        outer: Option<StorageBudget>,
        on_validated: impl FnOnce(&Scope) + Send,
    ) -> Result<Admission, StoreError> {
        if let Some(outer) = outer {
            outer.check()?;
        }
        validate_submission(&envelope)?;
        let limit = self.config.max_event_bytes;
        inbox_event_size(&envelope, limit).map_err(|error| match error {
            PayloadSizeError::TooLarge => StoreError::InboxEventTooLarge { limit },
            PayloadSizeError::TooDeep => {
                StoreError::Invalid("event exceeds inbox nesting limit".into())
            }
            PayloadSizeError::Encoding => {
                StoreError::Invalid("could not serialize inbox event".into())
            }
        })?;
        on_validated(&envelope.scope);
        self.admit(envelope, outer)
            .await
            .map(|(admission, _)| admission)
    }

    /// Call only after checking submission validity and the durable event bounds.
    /// A duplicate returns the sequence of the retained queue entry or receipt.
    pub(crate) async fn ingest_prechecked_with_sequence(
        &self,
        envelope: Envelope,
        outer: Option<StorageBudget>,
    ) -> Result<(Admission, u64), StoreError> {
        self.admit(envelope, outer).await
    }

    async fn admit(
        &self,
        envelope: Envelope,
        outer: Option<StorageBudget>,
    ) -> Result<(Admission, u64), StoreError> {
        let budget = self.budget(outer)?;
        let scope = envelope.scope.clone();
        let draft_stop = authenticated_draft_stop(&envelope);
        let (admission, sequence) = self
            .transact(
                InboxScope::Queue(&scope),
                budget,
                None,
                &mut Some(envelope),
                |record, input| {
                    let envelope = input.as_ref().expect("pending admission input");
                    let now = self.now();
                    let partition = record.view();
                    let duplicate = partition
                        .queue
                        .iter()
                        .find(|e| e.envelope.id == envelope.id)
                        .map(|e| e.sequence);
                    let cutoff = self.receipt_cutoff(now);
                    let duplicate = duplicate.or_else(|| {
                        partition.receipts.retained_sequence_of(
                            &envelope.id,
                            cutoff,
                            self.config.receipt_capacity,
                            matches!(record, InboxProposal::Pinned(_)),
                        )
                    });
                    if let Some(sequence) = duplicate {
                        return Ok(if self.needs_retention_prune(partition, cutoff) {
                            self.prune(&mut record.to_mut().inbox, cutoff);
                            RecordChange::Write((Admission::Duplicate, sequence))
                        } else {
                            RecordChange::ReadOnly((Admission::Duplicate, sequence))
                        });
                    }

                    let sequence = partition.next_sequence;
                    let next_sequence = sequence
                        .checked_add(1)
                        .ok_or_else(|| StoreError::Invalid("event sequence exhausted".into()))?;
                    let len = partition.queue.len();
                    let capacity = self.config.capacity_per_scope;
                    if len >= capacity {
                        if record.control().frozen {
                            return Err(StoreError::Capacity);
                        }
                        if crate::scheduler::can_reclaim(partition, now, len - capacity + 1) {
                            crate::scheduler::prune_inactive(&mut record.to_mut().inbox, now);
                        } else if len != capacity
                            || !draft_stop.is_some_and(|id| {
                                partition.queue.front().is_some_and(|head| {
                                    head.envelope.scope == scope
                                        && head.draft.is_some_and(|draft| {
                                            draft.id.get() == id && !draft.stopped
                                        })
                                })
                            })
                        {
                            return Err(StoreError::Capacity);
                        }
                    }
                    let partition = &mut record.to_mut().inbox;
                    self.prune(partition, cutoff);
                    if let Some(draft_id) = draft_stop {
                        partition
                            .draft_stops
                            .retain(|stop| stop.draft_id != draft_id);
                        partition.draft_stops.push_back(DraftStop {
                            draft_id,
                            received_at_ms: now,
                        });
                        // The same CAS that admits Stop latches it onto the
                        // bound attempt, independently of receipt retention.
                        if let Some(entry) = partition.queue.front_mut()
                            && entry.envelope.scope == scope
                            && let Some(draft) = &mut entry.draft
                            && draft.id.get() == draft_id
                        {
                            draft.stopped = true;
                        }
                        while partition.draft_stops.len() > self.config.receipt_capacity {
                            partition.draft_stops.pop_front();
                        }
                    }
                    partition.next_sequence = next_sequence;
                    partition.queue.push_back(Entry::pending(
                        sequence,
                        input.take().expect("pending admission input"),
                        None,
                    ));
                    Ok(RecordChange::Write((Admission::Accepted, sequence)))
                },
                |mut record, input, rejection| {
                    rejection.require_conflict()?;
                    if input.is_none() {
                        *input = Some(Arc::unwrap_or_clone(
                            record.queue.pop_back().expect("proposed tail").envelope,
                        ));
                    }
                    Ok(())
                },
            )
            .await?;
        if admission == Admission::Accepted {
            self.changed.notify_one();
        }
        // Wake the runtime even if a known commit came back too late to
        // acknowledge upstream. An unacknowledged commit is found by polling.
        budget.check()?;
        Ok((admission, sequence))
    }

    pub async fn inspect(&self, scope: &Scope) -> Result<Partition, StoreError> {
        Ok(self
            .load_proposal(scope, self.budget(None)?)
            .await?
            .map_or_else(Partition::default, InboxProposal::into_partition))
    }

    pub(crate) async fn inspect_projected<T>(
        &self,
        scope: &Scope,
        project: impl FnOnce(Option<(InboxView<'_>, RecordControl)>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let budget = self.budget(None)?;
        let row = self.load_proposal(scope, budget).await?;
        let result = project(row.as_ref().map(|row| (row.view(), row.control())))?;
        budget.check()?;
        Ok(result)
    }

    /// One bounded page of the due work index. Continuations keep the cutoff
    /// from the first page. Claims still recheck the head.
    pub async fn discover(
        &self,
        after: Option<&DiscoveryCursor>,
        limit: usize,
    ) -> Result<(Vec<Candidate>, Option<DiscoveryCursor>), StoreError> {
        let page = self.discover_page(after, limit, false).await?;
        Ok((page.candidates, page.next))
    }

    pub(crate) async fn discover_page(
        &self,
        cursor: Option<&DiscoveryCursor>,
        limit: usize,
        defer_record_errors: bool,
    ) -> Result<DiscoveryPage, StoreError> {
        validate_page(limit)?;
        let backend = self.repository.backend();
        let (cutoff_ms, after) = cursor.map_or_else(
            || (self.now(), None),
            |cursor| (cursor.cutoff_ms, Some(&cursor.after)),
        );
        let page = self
            .timed(backend.scan_ready(after, cutoff_ms, limit))
            .await?;
        page.validate_request(after, cutoff_ms, limit)?;
        let mut next_transition_ms = page.next_due_ms();
        let (rows, next) = page.into_rows();
        let row_count = rows.len();
        let mut candidates = Vec::new();
        let mut observe_work = |position, scope, work| match work {
            ScopeWork::Ready(priority) => {
                candidates.push((position, Candidate { scope, priority }))
            }
            ScopeWork::WakeAt(at) => {
                next_transition_ms = Some(next_transition_ms.map_or(at, |earlier| earlier.min(at)));
            }
            ScopeWork::Idle => {}
        };
        let now = self.now();
        let mut maintenance = Vec::new();
        let mut positions = Vec::new();
        for (position, (scope, inbox)) in rows.into_iter().enumerate() {
            if let Some(work) = indexed_work(inbox, now) {
                observe_work(position, scope, work);
            } else {
                maintenance.push(scope);
                positions.push(position);
            }
        }
        let mixed = !maintenance.is_empty() && maintenance.len() != row_count;
        let mut record_error = None;
        let mut defer = |error| {
            if !defer_record_errors
                || matches!(&error, StoreError::Corrupt(_) | StoreError::Invalid(_))
            {
                return Err(error);
            }
            // Prefer unavailability for page-level health. Even when other
            // batches succeed, a partial page cannot prove a complete drain.
            if record_error.is_none() || matches!(&error, StoreError::Unavailable(_)) {
                record_error = Some(error);
            }
            Ok(())
        };
        let mut batch_size = cursor.map_or_else(BatchSize::default, |cursor| cursor.batch_size);
        let mut scopes = maintenance.into_iter();
        let mut positions = positions.into_iter();
        while !scopes.as_slice().is_empty() {
            let remaining = scopes.as_slice();
            let memory_count = batch_size.count(remaining.len());
            let pinned = self
                .repository
                .memory()
                .map(|memory| memory.pin_batch(&remaining[..memory_count]))
                .transpose()?;
            let (count, records) = if pinned.is_some() {
                (memory_count, None)
            } else {
                let budget = self.budget(None)?;
                let (count, result) = batch_size
                    .load(
                        remaining,
                        |batch| budget.wait(async move { backend.load_inboxes(batch).await }),
                        || budget.check(),
                    )
                    .await;
                match result {
                    Ok(records) if records.len() == count => (count, Some(records)),
                    Ok(_) => {
                        return Err(StoreError::Corrupt(
                            "store returned a mismatched inbox batch".into(),
                        ));
                    }
                    Err(error) => {
                        defer(error)?;
                        // A failed read isn't an absent record. Other scopes
                        // can progress, but this page cannot prove a drain.
                        drop(scopes.nth(count - 1));
                        let _ = positions.nth(count - 1);
                        continue;
                    }
                }
            };
            let mut pinned = pinned.into_iter().flatten();
            let mut records = records.into_iter().flatten();
            for (scope, position) in scopes.by_ref().zip(positions.by_ref()).take(count) {
                let record = if let Some(row) = pinned.next() {
                    row.map(InboxProposal::Pinned)
                } else {
                    records
                        .next()
                        .expect("validated inbox batch length")
                        .map(InboxProposal::Owned)
                };
                let record = record.ok_or_else(missing_indexed_inbox)?;
                let mut admitted = None;
                let work = match self
                    .discover_work(&scope, record, self.budget(None)?, &mut admitted)
                    .await
                {
                    Ok(work) => work,
                    Err(error) => {
                        defer(error)?;
                        admitted.map_or(ScopeWork::Idle, ScopeWork::Ready)
                    }
                };
                observe_work(position, scope, work);
            }
        }
        if mixed {
            candidates.sort_unstable_by_key(|&(position, _)| position);
        }
        Ok(DiscoveryPage {
            candidates: candidates
                .into_iter()
                .map(|(_, candidate)| candidate)
                .collect(),
            next: next.map(|after| DiscoveryCursor {
                cutoff_ms,
                after,
                batch_size,
            }),
            cutoff_ms,
            next_transition_ms,
            record_error,
        })
    }

    /// Return the first indexed deadline beyond the traversal cutoff. The
    /// caller checks it against the clock after this read has completed.
    pub(crate) async fn next_indexed_deadline(
        &self,
        cutoff_ms: u64,
    ) -> Result<Option<u64>, StoreError> {
        let Some(at_ms) = cutoff_ms.checked_add(1) else {
            return Ok(None);
        };
        let lower = ReadyCursor::from_deadline(at_ms);
        let page = self
            .timed(
                self.repository
                    .backend()
                    .scan_ready(Some(&lower), cutoff_ms, 1),
            )
            .await?;
        page.validate_request(Some(&lower), cutoff_ms, 1)?;
        Ok(page.next_due_ms())
    }

    /// Refresh a known scope without scanning the work index.
    pub(crate) fn refresh_scope<'a>(
        &'a self,
        scope: &'a Scope,
    ) -> impl Future<Output = Result<ScopeWork, StoreError>> + Send + 'a {
        // Keep the maintenance state off the worker's dispatch stack; only a
        // settlement that needs maintenance constructs this future.
        Box::pin(async move {
            let budget = self.budget(None)?;
            let Some(record) = self.load_proposal(scope, budget).await? else {
                return Ok(ScopeWork::Idle);
            };
            self.discover_work(scope, record, budget, &mut None).await
        })
    }

    async fn discover_work(
        &self,
        scope: &Scope,
        mut record: InboxProposal,
        budget: StorageBudget,
        admitted: &mut Option<Priority>,
    ) -> Result<ScopeWork, StoreError> {
        let refresh = |record: &mut InboxProposal,
                       attempt: &mut PromotionAttempt,
                       admitted: &mut Option<Priority>| {
            *admitted = None;
            let control = record.control();
            if control.frozen {
                return Ok(RecordChange::ReadOnly((ScopeWork::Idle, false)));
            }
            let now = self.now();
            let capacity = self.config.capacity_per_scope;
            let view = record.view();
            let next_schedule_at = control.inbox.next_schedule_at();
            if !crate::scheduler::needs_maintenance(view, now, capacity, next_schedule_at) {
                return Ok(RecordChange::ReadOnly((
                    scope_work(view, next_schedule_at, now),
                    false,
                )));
            }

            let partition = &mut record.to_mut().inbox;
            let next_sequence = partition.next_sequence;
            let (changed, processed) = crate::scheduler::maintain(
                partition,
                scope,
                now,
                capacity,
                attempt.cap,
                self.config.max_event_bytes,
            );
            attempt.processed = processed;
            let view = InboxView::from(&*partition);
            let next_schedule_at = if changed && next_schedule_at.is_some_and(|at| at <= now) {
                crate::scheduler::next_scheduled_at(view.jobs)
            } else {
                next_schedule_at
            };
            let work = scope_work(view, next_schedule_at, now);
            if changed
                && let ScopeWork::Ready(priority) = &work
                && partition
                    .queue
                    .front()
                    .is_some_and(|entry| entry.sequence < next_sequence)
            {
                // A failed promotion must not block an already-admitted head.
                // The worker's fresh claim can independently prune its obsolete
                // predecessors, but cannot claim a merely proposed occurrence.
                *admitted = Some(*priority);
            }
            Ok(if changed {
                let more = attempt.cap != usize::MAX
                    && !matches!(work, ScopeWork::Ready(_))
                    && crate::scheduler::needs_maintenance(view, now, capacity, next_schedule_at);
                RecordChange::Write((work, more))
            } else {
                RecordChange::ReadOnly((work, false))
            })
        };
        let mut attempt = PromotionAttempt {
            cap: usize::MAX,
            processed: 0,
        };
        for rounds_left in (0..64).rev() {
            budget.check()?;
            // Use the loaded snapshot for a no-work result or as the initial
            // proposal. A speculative error or definite CAS miss reloads it.
            let decision = refresh(&mut record, &mut attempt, admitted);
            budget.check()?;
            let mut initial = match decision {
                Ok(RecordChange::ReadOnly((head, _))) => return Ok(head),
                decision => Some(decision),
            };
            let (work, more) = self
                .transact(
                    InboxScope::Queue(scope),
                    budget,
                    Some(record),
                    &mut attempt,
                    |record, attempt| {
                        initial
                            .take()
                            .unwrap_or_else(|| refresh(record, attempt, admitted))
                    },
                    |_, attempt, rejection| match rejection {
                        CasRejection::Conflict => Ok(()),
                        CasRejection::RecordCapacity if attempt.processed > 1 => {
                            // The size limit is definitive for this proposal,
                            // not for a single occurrence apart from the scope.
                            attempt.cap = attempt.processed / 2;
                            Ok(())
                        }
                        CasRejection::RecordCapacity => Err(StoreError::RecordCapacity),
                    },
                )
                .await?;
            budget.check()?;
            if !more {
                return Ok(work);
            }
            if rounds_left == 0 {
                break;
            }
            // The capped commit may have only rejected jobs, leaving no head
            // and the very same index key. Do not advance past this scope.
            record = self
                .load_proposal(scope, budget)
                .await?
                .ok_or_else(missing_indexed_inbox)?;
        }
        Err(StoreError::Conflict)
    }

    /// Claim a ready head without imposing the runtime's attempt policy.
    /// Obsolete jobs are removed from the front only, and never under a live lease.
    /// An exhausted attempt counter cannot grant another lease.
    /// An expired grant that never reached the caller returns [`StoreError::LeaseLost`].
    pub async fn claim(&self, scope: &Scope, ttl: Duration) -> Result<Option<Claim>, StoreError> {
        match self.claim_inner(scope, ttl, None).await? {
            ClaimOutcome::Claimed((claim, _)) => Ok(Some(claim)),
            _ => Ok(None),
        }
    }

    pub(crate) async fn claim_for_runtime(
        &self,
        scope: &Scope,
        ttl: Duration,
        max_attempts: u32,
    ) -> Result<ClaimOutcome<(Claim, u64)>, StoreError> {
        self.claim_inner(scope, ttl, Some(max_attempts)).await
    }

    async fn claim_pending(
        &self,
        scope: &Scope,
        ttl: Duration,
        max_attempts: Option<u32>,
        budget: StorageBudget,
    ) -> Result<ClaimOutcome<(Claim, u64)>, StoreError> {
        let mut owner = None;
        for _ in 0..64 {
            let read_at = self.now();
            let Some(head) = budget
                .wait(self.repository.backend().load_inbox_head(
                    scope,
                    read_at,
                    max_attempts,
                    budget,
                ))
                .await?
            else {
                return Ok(ClaimOutcome::Unavailable {
                    scan_jobs: false,
                    wake_at: None,
                });
            };
            let control = head.control;
            if head.entry.is_some() != control.needs_claim_head(read_at, max_attempts) {
                return Err(StoreError::Corrupt(
                    "inconsistent inbox head projection".into(),
                ));
            }
            if control.frozen {
                return Ok(ClaimOutcome::Unavailable {
                    scan_jobs: false,
                    wake_at: None,
                });
            }
            let now = self.now();
            let next_schedule_at = control.inbox.next_schedule_at();
            if head.entry.is_none() && control.needs_claim_head(now, max_attempts) {
                // The active head became claimable while the read was in flight.
                continue;
            }
            if head.entry.is_none() && !control.head_is_due(now) {
                let wake_at = work_from_head(
                    control
                        .inbox
                        .head_due_at()
                        .zip(control.inbox.head.map(|head| head.priority)),
                    live_lease_until(control.inbox.lease, now),
                    next_schedule_at,
                    now,
                )
                .wake_at();
                return Ok(ClaimOutcome::Unavailable {
                    scan_jobs: max_attempts.is_some()
                        && control.inbox.head.is_none()
                        && next_schedule_at.is_some_and(|at| at <= now),
                    wake_at,
                });
            }
            if let (Some(entry), Some(head)) = (head.entry, control.inbox.head) {
                if &entry.envelope.scope != scope {
                    return Err(StoreError::Corrupt(
                        "inbox head does not belong to its scope record".into(),
                    ));
                }
                let (claim, lease, deadline) =
                    self.prepare_claim(entry, head.attempts, control.inbox.fence, ttl, &mut owner)?;
                let next = control.grant_inbox(lease)?;
                budget.check()?;
                let write = self.repository.backend().compare_exchange_lease(
                    scope,
                    control,
                    next,
                    Some(deadline),
                );
                if self.repository.acknowledge_cas(Some(budget), write).await? {
                    return Ok(ClaimOutcome::Claimed((claim, lease.expires_at_ms)));
                }
                tokio::task::yield_now().await;
                continue;
            }

            // Pruning an inactive head or holding an exhausted one requires
            // a full inbox read. Retry if the control changed after the probe.
            let Some(mut record) = self
                .load_proposal(scope, budget)
                .await?
                .filter(|record| record.control() == control)
            else {
                tokio::task::yield_now().await;
                continue;
            };
            let now = self.now();
            let pruned = crate::scheduler::can_prune_head(record.view(), now)
                && crate::scheduler::prune_inactive_head(&mut record.to_mut().inbox, now);
            let partition = record.view();
            let entry = partition
                .queue
                .front()
                .filter(|entry| entry.status == EntryStatus::Ready && entry.not_before_ms <= now);
            let (outcome, deadline) = match entry {
                None => {
                    // A pruned head can make room for jobs even with a blocked follower.
                    let scan_jobs = max_attempts.is_some()
                        && (pruned || partition.queue.is_empty())
                        && crate::scheduler::needs_maintenance(
                            partition,
                            now,
                            self.config.capacity_per_scope,
                            next_schedule_at,
                        );
                    let outcome = ClaimOutcome::Unavailable {
                        scan_jobs,
                        wake_at: scope_work(partition, next_schedule_at, now).wake_at(),
                    };
                    if !pruned {
                        return Ok(outcome);
                    }
                    (outcome, None)
                }
                Some(entry) => {
                    if &entry.envelope.scope != scope {
                        return Err(StoreError::Corrupt(
                            "inbox head does not belong to its scope record".into(),
                        ));
                    }
                    let attempts = partition.head_attempts;
                    if max_attempts.is_some_and(|limit| attempts >= limit) {
                        // Hold an interrupted head without spending another attempt.
                        let partition = &mut record.to_mut().inbox;
                        let entry = &mut partition.queue[0];
                        entry.status = EntryStatus::Held;
                        entry.not_before_ms = 0;
                        entry.last_error =
                            Some("attempt limit exceeded after interrupted execution".into());
                        partition.lease = None;
                        (
                            ClaimOutcome::AttemptLimit {
                                sequence: entry.sequence,
                                kind: entry.envelope.event.kind(),
                                attempts,
                                follow_up: self.follow_up(
                                    (&*partition).into(),
                                    next_schedule_at,
                                    now,
                                ),
                            },
                            None,
                        )
                    } else {
                        let (claim, lease, deadline) = self.prepare_claim(
                            entry.clone(),
                            attempts,
                            partition.fence,
                            ttl,
                            &mut owner,
                        )?;
                        let partition = &mut record.to_mut().inbox;
                        partition.head_attempts = claim.attempt;
                        partition.fence = lease.token.fence;
                        partition.lease = Some(lease);
                        (
                            ClaimOutcome::Claimed((claim, lease.expires_at_ms)),
                            Some(deadline),
                        )
                    }
                }
            };
            budget.check()?;
            if self
                .repository
                .write_inbox(
                    scope,
                    control,
                    &mut record.into_partition(),
                    deadline,
                    budget,
                )
                .await?
            {
                return Ok(outcome);
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict)
    }

    fn prepare_claim(
        &self,
        entry: Entry,
        attempts: u32,
        fence: u64,
        ttl: Duration,
        owner: &mut Option<Uuid>,
    ) -> Result<(Claim, Lease, WriteDeadline), StoreError> {
        let expires_at_ms = lease_expiry(self.clock.deadline_after_wide(ttl))?;
        let deadline = WriteDeadline::from_clock(&self.clock, expires_at_ms)?;
        let attempt = attempts
            .checked_add(1)
            .ok_or_else(|| StoreError::Invalid("inbox attempt counter exhausted".into()))?;
        let fence = fence
            .checked_add(1)
            .ok_or_else(|| StoreError::Invalid("inbox fence exhausted".into()))?;
        let token = LeaseToken {
            owner: *owner.get_or_insert_with(Uuid::new_v4),
            fence,
        };
        Ok((
            Claim {
                token,
                entry,
                attempt,
            },
            Lease {
                token,
                expires_at_ms,
            },
            deadline,
        ))
    }

    async fn claim_inner(
        &self,
        scope: &Scope,
        ttl: Duration,
        max_attempts: Option<u32>,
    ) -> Result<ClaimOutcome<(Claim, u64)>, StoreError> {
        validate_lease_ttl(ttl)?;
        let budget = self.budget(None)?;
        let outcome = self
            .claim_pending(scope, ttl, max_attempts, budget)
            .await
            .or_else(|error| match error {
                // The store clock may put the head's delay or the prior lease
                // in the future even when this process estimates it has passed.
                StoreError::Busy { until_ms } => Ok(ClaimOutcome::Unavailable {
                    scan_jobs: false,
                    wake_at: (until_ms > self.now()).then_some(until_ms),
                }),
                error => Err(error),
            })?;
        let budget_error = budget.check().err();
        if let ClaimOutcome::Claimed((claim, expires)) = &outcome
            && (budget_error.is_some() || self.now() >= *expires)
        {
            // Acknowledged, but never handed to a handler or to the caller.
            // Refund only while this exact claim still owns the queue head.
            // Keep this cold transaction out of every worker's claim future.
            match Box::pin(self.refund_unstarted_claim(scope, claim.fence())).await {
                Ok(()) => {}
                Err(error @ (StoreError::Corrupt(_) | StoreError::Invalid(_))) => {
                    return Err(error);
                }
                Err(error) => tracing::warn!(
                    error_code = error.code(),
                    "unstarted inbox claim refund failed"
                ),
            }
            return Err(budget_error.unwrap_or(StoreError::LeaseLost));
        }
        if let Some(error) = budget_error {
            return Err(error);
        }
        Ok(outcome)
    }

    async fn refund_unstarted_claim(
        &self,
        scope: &Scope,
        fence: EventFence,
    ) -> Result<(), StoreError> {
        let refund = |allow_live| async move {
            let budget = self.budget(None)?;
            let released = self
                .repository
                .update_lease(scope, Some(budget), |control| {
                    let inbox = &mut control.inbox;
                    let Some(lease) = inbox.lease.filter(|lease| lease.token == fence.token) else {
                        return Ok(RecordChange::ReadOnly(false));
                    };
                    if inbox
                        .head
                        .is_none_or(|head| head.sequence != fence.sequence)
                    {
                        return Err(StoreError::Corrupt(
                            "unstarted claim does not match its inbox head".into(),
                        ));
                    }
                    inbox.refund_attempt()?;
                    if allow_live && self.now() < lease.expires_at_ms {
                        Ok(RecordChange::Fenced(
                            true,
                            WriteDeadline::from_clock(&self.clock, lease.expires_at_ms)?,
                        ))
                    } else {
                        Ok(RecordChange::Write(true))
                    }
                })
                .await?;
            if released {
                self.changed.notify_one();
            }
            budget.check()
        };
        match refund(true).await {
            // A lock wait can cross expiry. The exact token must still match,
            // and the storage clock must confirm expiry on the second path.
            Err(StoreError::LeaseLost) => refund(false).await,
            result => result,
        }
    }

    /// Extend the current claim if the proposed expiry is later. A shorter or
    /// equal valid renewal leaves the expiry and record version unchanged.
    pub async fn renew(&self, claim: &Claim, ttl: Duration) -> Result<(), StoreError> {
        self.renew_fenced(&claim.entry.envelope.scope, claim.fence(), ttl, None)
            .await
            .map(|_| ())
    }

    pub(crate) async fn renew_fenced(
        &self,
        scope: &Scope,
        fence: EventFence,
        ttl: Duration,
        outer: Option<StorageBudget>,
    ) -> Result<u64, StoreError> {
        validate_lease_ttl(ttl)?;
        let budget = self.budget(outer)?;
        let expires_at_ms = self
            .repository
            .update_lease(scope, Some(budget), |control| {
                let (now, deadline) = self.clock.now_and_deadline_after_wide(ttl);
                let lease = control.inbox.authorize(fence, now)?;
                let expires_at_ms = lease_expiry(deadline)?;
                if expires_at_ms <= lease.expires_at_ms {
                    return Ok(RecordChange::ReadOnly(lease.expires_at_ms));
                }
                control.inbox.lease = Some(Lease {
                    expires_at_ms,
                    ..lease
                });
                Ok(RecordChange::Fenced(
                    expires_at_ms,
                    WriteDeadline::from_clock(&self.clock, lease.expires_at_ms)?,
                ))
            })
            .await?;
        budget.check()?;
        if self.now() >= expires_at_ms {
            return Err(StoreError::LeaseLost);
        }
        Ok(expires_at_ms)
    }

    pub async fn complete(&self, claim: &Claim) -> Result<(), StoreError> {
        self.settle_success(&claim.entry.envelope.scope, claim.fence(), Wake::OnWrite)
            .await
            .map(|_| ())
    }

    pub(crate) async fn complete_fenced(
        &self,
        scope: &Scope,
        fence: EventFence,
    ) -> Result<FollowUp, StoreError> {
        self.settle_success(scope, fence, Wake::Silent).await
    }

    async fn settle_success(
        &self,
        scope: &Scope,
        fence: EventFence,
        wake: Wake,
    ) -> Result<FollowUp, StoreError> {
        let wants_follow_up = matches!(wake, Wake::Silent);
        let budget = self.budget(None)?;
        if let Some((control, now)) = self
            .repository
            .complete_inbox_head(scope, fence, &self.clock, budget, self.retention)
            .await?
        {
            if !wants_follow_up {
                self.changed.notify_one();
            }
            budget.check()?;
            return Ok(if wants_follow_up {
                indexed_work(control, now).map_or(FollowUp::Refresh, FollowUp::Known)
            } else {
                FollowUp::Known(ScopeWork::Idle)
            });
        }
        self.decide_in_budget(InboxScope::Queue(scope), wake, budget, |record| {
            let now = self.now();
            let (lease, _) = record.view().claim_head(fence, now)?;
            let deadline = WriteDeadline::from_clock(&self.clock, lease.expires_at_ms)?;
            let next_schedule_at = record.control().inbox.next_schedule_at();
            let partition = &mut record.to_mut().inbox;
            let rescheduled = self.finish(partition, now, ReceiptOutcome::Completed)?;
            if !wants_follow_up {
                return Ok(RecordChange::Fenced(
                    FollowUp::Known(ScopeWork::Idle),
                    deadline,
                ));
            }
            // Completing a queued job can add a deadline, but cannot remove
            // one: the queued occurrence was not part of the schedule projection.
            let next_schedule_at = next_schedule_at.into_iter().chain(rescheduled).min();
            Ok(RecordChange::Fenced(
                self.follow_up((&*partition).into(), next_schedule_at, now),
                deadline,
            ))
        })
        .await
    }

    fn follow_up(&self, view: InboxView<'_>, next_schedule_at: Option<u64>, now: u64) -> FollowUp {
        if crate::scheduler::needs_maintenance(
            view,
            now,
            self.config.capacity_per_scope,
            next_schedule_at,
        ) {
            FollowUp::Refresh
        } else {
            FollowUp::Known(scope_work(view, next_schedule_at, now))
        }
    }

    pub(crate) async fn release_claim(
        &self,
        scope: &Scope,
        fence: EventFence,
    ) -> Result<(), StoreError> {
        let budget = self.budget(None)?;
        self.repository
            .update_lease(scope, Some(budget), |control| {
                let lease = control.inbox.require_lease(fence, self.now())?;
                control.inbox.lease = None;
                Ok(RecordChange::Fenced(
                    (),
                    WriteDeadline::from_clock(&self.clock, lease.expires_at_ms)?,
                ))
            })
            .await?;
        budget.check()
    }

    /// None holds the event for inspection. Relative delays are rounded up to
    /// milliseconds; an absolute deadline is used unchanged. An unrepresentable
    /// deadline returns an error without changing the claim.
    pub async fn fail(
        &self,
        claim: &Claim,
        error: &str,
        retry: Option<RetrySchedule>,
    ) -> Result<(), StoreError> {
        self.settle_failure(
            &claim.entry.envelope.scope,
            claim.fence(),
            error,
            retry,
            Wake::OnWrite,
        )
        .await
        .map(|_| ())
    }

    /// Return the acknowledged failure outcome and scope work exposed by it.
    /// An unrepresentable retry deadline holds the head.
    pub(crate) async fn fail_worker(
        &self,
        scope: &Scope,
        fence: EventFence,
        error: &(impl fmt::Display + Sync + ?Sized),
        retry: Option<RetrySchedule>,
    ) -> Result<FailureSettlement, StoreError> {
        self.settle_failure(scope, fence, error, retry, Wake::Silent)
            .await
    }

    async fn settle_failure(
        &self,
        scope: &Scope,
        fence: EventFence,
        error: &(impl fmt::Display + Sync + ?Sized),
        retry: Option<RetrySchedule>,
        wake: Wake,
    ) -> Result<FailureSettlement, StoreError> {
        let due = retry
            .map(|schedule| match schedule {
                RetrySchedule::After(delay) => self.clock.deadline_after_wide(delay),
                RetrySchedule::At(at) => at.as_millis(),
            })
            .map(u64::try_from)
            .transpose();
        let (due, error_prefix) = match due {
            Ok(due) => (due, ""),
            Err(_) if matches!(wake, Wake::Silent) => {
                (None, "retry deadline cannot be persisted: ")
            }
            Err(_) => return Err(StoreError::Invalid("retry deadline overflow".into())),
        };
        let budget = self.budget(None)?;
        let settlement = self
            .transact(
                InboxScope::Queue(scope),
                budget,
                None,
                &mut None,
                |record, reason: &mut Option<String>| {
                    let now = self.now();
                    let (lease, _) = record.view().claim_head(fence, now)?;
                    let deadline = WriteDeadline::from_clock(&self.clock, lease.expires_at_ms)?;
                    let text = match reason.take() {
                        Some(text) => text,
                        None => {
                            let mut reason = FailureReason {
                                text: String::new(),
                                remaining: 1024,
                            };
                            fmt::write(&mut reason, format_args!("{error_prefix}{error}"))
                                .map_err(|_| {
                                    StoreError::Invalid("could not format inbox failure".into())
                                })?;
                            reason.text
                        }
                    };
                    let next_schedule_at = record.control().inbox.next_schedule_at();
                    let partition = &mut record.to_mut().inbox;
                    let entry = &mut partition.queue[0];
                    entry.last_error = Some(text);
                    entry.not_before_ms = due.unwrap_or(0);
                    entry.status = if due.is_some() {
                        EntryStatus::Ready
                    } else {
                        EntryStatus::Held
                    };
                    partition.lease = None;
                    let follow_up = match wake {
                        Wake::OnWrite => FollowUp::Known(ScopeWork::Idle),
                        Wake::Silent => self.follow_up((&*partition).into(), next_schedule_at, now),
                    };
                    Ok(RecordChange::Fenced(
                        FailureSettlement {
                            retry_scheduled: due.is_some(),
                            follow_up,
                        },
                        deadline,
                    ))
                },
                |mut partition, reason, rejection| {
                    rejection.require_conflict()?;
                    *reason = partition.queue[0].last_error.take();
                    Ok(())
                },
            )
            .await?;
        if matches!(wake, Wake::OnWrite) {
            self.changed.notify_one();
        }
        budget.check()?;
        Ok(settlement)
    }

    /// Retry or discard exactly the inspected held occurrence. A new attempt
    /// or re-admission expires the review, even if the event ID is unchanged.
    /// Retrying a cancelled or superseded scheduled occurrence returns [`StoreError::JobCancelled`].
    /// Frozen sources require completed-handoff maintenance via [`Self::discard_retired`].
    pub async fn resolve_held(
        &self,
        scope: &Scope,
        reviewed: HeldHead<'_>,
        resolution: HeldResolution,
    ) -> Result<(), StoreError> {
        if &reviewed.entry.envelope.scope != scope {
            return Err(StoreError::Conflict);
        }
        self.decide(InboxScope::Queue(scope), Wake::OnWrite, |record| {
            let now = self.now();
            record.control().require_available()?;
            let partition = record.view();
            if let Some(lease) = partition.lease.filter(|lease| lease.expires_at_ms > now) {
                return Err(StoreError::Busy {
                    until_ms: lease.expires_at_ms,
                });
            }
            if partition.fence != reviewed.fence {
                return Err(StoreError::Conflict);
            }
            let entry = partition
                .queue
                .front()
                .filter(|entry| {
                    entry.sequence == reviewed.entry.sequence
                        && entry.envelope.id == reviewed.entry.envelope.id
                        && &entry.envelope.scope == scope
                        && entry.status == EntryStatus::Held
                })
                .ok_or(StoreError::Conflict)?;
            if matches!(resolution, HeldResolution::Retry)
                && !crate::scheduler::entry_active(partition.jobs, entry)
            {
                return Err(StoreError::JobCancelled);
            }
            let partition = &mut record.to_mut().inbox;
            match resolution {
                HeldResolution::Discard => {
                    self.finish(partition, now, ReceiptOutcome::Discarded)?;
                }
                HeldResolution::Retry => {
                    let entry = &mut partition.queue[0];
                    entry.status = EntryStatus::Ready;
                    partition.head_attempts = 0;
                    entry.not_before_ms = 0;
                    partition.lease = None;
                }
            }
            Ok(RecordChange::Write(()))
        })
        .await
    }

    pub(crate) async fn mutate_job(
        &self,
        scope: &Scope,
        change: &crate::scheduler::Mutation,
        limits: &crate::scheduler::Limits,
        existing_job: crate::scheduler::ExistingJob,
    ) -> Result<bool, StoreError> {
        self.decide(InboxScope::Queue(scope), Wake::OnWrite, |record| {
            record.control().require_available()?;
            if let Some(plan) = change.prepare(record.view(), limits, existing_job)? {
                plan.apply(&mut record.to_mut().inbox);
                Ok(RecordChange::Write(true))
            } else {
                Ok(RecordChange::ReadOnly(false))
            }
        })
        .await
    }

    pub(crate) async fn forget_job(
        &self,
        scope: &Scope,
        id: &crate::scheduler::JobId,
    ) -> Result<(), StoreError> {
        self.decide(InboxScope::Queue(scope), Wake::Silent, |record| {
            record.control().require_available()?;
            let Some(job) = record.view().jobs.get(id) else {
                return Ok(RecordChange::ReadOnly(()));
            };
            if !matches!(
                job.phase,
                crate::scheduler::Phase::Complete
                    | crate::scheduler::Phase::Cancelled
                    | crate::scheduler::Phase::Rejected
            ) {
                return Err(StoreError::Invalid(
                    "only archived jobs can be forgotten".into(),
                ));
            }
            record.to_mut().inbox.jobs.remove(id);
            Ok(RecordChange::Write(()))
        })
        .await
    }

    fn finish(
        &self,
        partition: &mut Partition,
        now: u64,
        outcome: ReceiptOutcome,
    ) -> Result<Option<u64>, StoreError> {
        let rescheduled = if let Some(entry) = partition.pop_head() {
            let finish =
                crate::scheduler::prepare_finish(&mut partition.jobs, &entry, outcome, now)?;
            let rescheduled = finish.as_ref().and_then(|finish| finish.next_due_at());
            record_receipt(&mut partition.receipts, entry, now, outcome)?;
            if let Some(finish) = finish {
                finish.apply();
            }
            rescheduled
        } else {
            None
        };
        self.prune(partition, self.receipt_cutoff(now));
        Ok(rescheduled)
    }

    fn receipt_cutoff(&self, now: u64) -> Option<u64> {
        self.retention.cutoff(now)
    }

    fn needs_retention_prune(&self, partition: InboxView<'_>, cutoff: Option<u64>) -> bool {
        let capacity = self.config.receipt_capacity;
        partition.receipts.needs_prune(cutoff, capacity)
            || partition.draft_stops.len() > capacity
            || cutoff.is_some_and(|cutoff| {
                partition
                    .draft_stops
                    .iter()
                    .any(|stop| stop.received_at_ms <= cutoff)
            })
    }

    fn prune(&self, partition: &mut Partition, cutoff: Option<u64>) {
        self.retention
            .prune(&mut partition.receipts, &mut partition.draft_stops, cutoff);
    }
}

// Retain a prefix measured in Unicode scalar values, not bytes.
struct FailureReason {
    text: String,
    remaining: usize,
}

impl fmt::Write for FailureReason {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if self.remaining == 0 {
            return Ok(());
        }
        for (index, _) in text.char_indices() {
            if self.remaining == 0 {
                self.text.push_str(&text[..index]);
                return Ok(());
            }
            self.remaining -= 1;
        }
        self.text.push_str(text);
        Ok(())
    }
}

fn missing_indexed_inbox() -> StoreError {
    StoreError::Corrupt("work index points to a missing inbox".into())
}

#[derive(Debug)]
pub(crate) enum ScopeWork {
    Ready(Priority),
    WakeAt(u64),
    Idle,
}

impl ScopeWork {
    pub(crate) fn wake_at(&self) -> Option<u64> {
        match *self {
            Self::WakeAt(at) => Some(at),
            Self::Ready(_) | Self::Idle => None,
        }
    }
}

fn scope_work(view: InboxView<'_>, next_schedule_at: Option<u64>, now: u64) -> ScopeWork {
    let head = view
        .queue
        .front()
        .filter(|head| head.status == EntryStatus::Ready)
        .map(|head| (head.not_before_ms, head.envelope.event.priority()));
    work_from_head(
        head,
        live_lease_until(view.lease, now),
        next_schedule_at,
        now,
    )
}

/// If the readiness snapshot already determines the outcome, discovery
/// need not fetch a payload or even round-trip to the store again.
fn indexed_work(inbox: InboxControl, now: u64) -> Option<ScopeWork> {
    let next_schedule = inbox.next_schedule_at();
    let lease_until = live_lease_until(inbox.lease, now);
    if next_schedule.is_some_and(|due| due <= now)
        || lease_until.is_none() && inbox.head.is_some_and(|head| !head.active)
    {
        return None;
    }
    let head = inbox
        .head_due_at()
        .zip(inbox.head.map(|head| head.priority));
    Some(work_from_head(head, lease_until, next_schedule, now))
}

fn live_lease_until(lease: Option<Lease>, now: u64) -> Option<u64> {
    lease
        .map(|lease| lease.expires_at_ms)
        .filter(|&until| until > now)
}

fn work_from_head(
    head: Option<(u64, Priority)>,
    lease_until: Option<u64>,
    next_schedule_at: Option<u64>,
    now: u64,
) -> ScopeWork {
    let head_due = if let Some(lease_until) = lease_until {
        Some(lease_until)
    } else if let Some((at, priority)) = head {
        if at <= now {
            return ScopeWork::Ready(priority);
        }
        Some(at)
    } else {
        None
    };
    // A due job blocked by capacity is not a timed transition. Completing
    // or pruning an entry will recheck it when a slot actually opens.
    head_due
        .into_iter()
        .chain(next_schedule_at.filter(|&at| at > now))
        .min()
        .map_or(ScopeWork::Idle, ScopeWork::WakeAt)
}

fn validate_lease_ttl(ttl: Duration) -> Result<(), StoreError> {
    let ms = u64::try_from(ttl.as_millis())
        .map_err(|_| StoreError::Invalid("inbox lease duration is too large".into()))?;
    if ms == 0 {
        return Err(StoreError::Invalid("invalid inbox lease/deadline".into()));
    }
    Ok(())
}

fn lease_expiry(deadline: u128) -> Result<u64, StoreError> {
    u64::try_from(deadline).map_err(|_| StoreError::Invalid("inbox lease deadline overflow".into()))
}

impl<'a> InboxView<'a> {
    pub(crate) fn require_fence(
        self,
        fence: EventFence,
        now: u64,
    ) -> Result<&'a Entry, StoreError> {
        self.claim_head(fence, now).map(|(_, entry)| entry)
    }

    fn claim_head(self, fence: EventFence, now: u64) -> Result<(Lease, &'a Entry), StoreError> {
        let lease = self
            .lease
            .filter(|lease| lease.token == fence.token && lease.expires_at_ms > now)
            .ok_or(StoreError::LeaseLost)?;
        let entry = self
            .queue
            .front()
            .filter(|entry| entry.sequence == fence.sequence)
            .ok_or(StoreError::LeaseLost)?;
        Ok((lease, entry))
    }

    pub(crate) fn authorize_commit(
        self,
        fence: EventFence,
        event: Option<&EventId>,
        now: u64,
    ) -> Result<Lease, StoreError> {
        let (lease, entry) = self.claim_head(fence, now)?;
        if event.is_some_and(|id| id != &entry.envelope.id) {
            return Err(StoreError::Invalid(
                "event ID does not match the inbox claim".into(),
            ));
        }
        if !crate::scheduler::entry_active(self.jobs, entry) {
            return Err(StoreError::JobCancelled);
        }
        Ok(lease)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        event::Event,
        model::{BotId, UserId},
        runtime::{Context, Handler, HandlerError, Pipeline, Runtime, RuntimeConfig},
        scheduler::{JobId, Phase, Schedule, Scheduler},
        store::{MemoryStore, Page, ReadyPage, RecordControl, RecordUpdate, StateRow},
    };
    use async_trait::async_trait;
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio_util::sync::CancellationToken;

    fn event(user: i64) -> Envelope {
        Envelope {
            id: EventId("indexed-event".into()),
            scope: Scope::private(BotId(1), UserId(user)),
            actor: None,
            actor_language_code: None,
            received_at_ms: 0,
            event: Event::Internal {
                name: "indexed-event".into(),
                payload: serde_json::Value::Null.into(),
            },
            message_metadata: None,
            raw: None,
        }
    }

    async fn schedule_due(scheduler: &Scheduler, scope: &Scope) {
        scheduler
            .schedule(
                scope,
                Schedule::once(
                    JobId("discovery-job".into()),
                    "maintenance".into(),
                    serde_json::Value::Null,
                    0,
                ),
            )
            .await
            .unwrap();
    }

    async fn advance_in_this_poll(duration: Duration) {
        std::future::poll_fn(|cx| {
            let mut advance = std::pin::pin!(tokio::time::advance(duration));
            let _ = advance.as_mut().poll(cx);
            std::task::Poll::Ready(())
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn only_the_matching_recipient_stop_can_use_the_reserved_fifo_slot() {
        use crate::{
            draft,
            engine::{Engine, EngineError, Transition},
            model::Screen,
            simulation::SimulatedTransport,
        };

        let store = Arc::new(MemoryStore::default());
        let transport = Arc::new(SimulatedTransport::default());
        let engine = Engine::new(store.clone(), transport.clone());
        let inbox = Inbox::new(
            store,
            InboxConfig {
                capacity_per_scope: 2,
                ..Default::default()
            },
        )
        .unwrap();
        let first = event(1);
        let scope = &first.scope;
        let ttl = Duration::from_secs(5);
        assert_eq!(
            inbox.ingest(first.clone()).await.unwrap(),
            Admission::Accepted
        );
        let claim = inbox.claim(scope, ttl).await.unwrap().unwrap();
        let context = Context::from_claim(claim.clone(), CancellationToken::new());
        let draft = draft::Session::for_event(&engine, &context).await.unwrap();
        let envelope = |id: &str, actor, event| Envelope {
            id: EventId(id.into()),
            actor,
            event,
            ..first.clone()
        };
        let follower = envelope("follower", scope.owner, first.event.clone());
        assert_eq!(
            inbox.ingest(follower.clone()).await.unwrap(),
            Admission::Accepted
        );
        let stop = Event::GenerationStopped {
            draft_id: draft.id.get(),
        };
        for e in [
            envelope("ordinary", scope.owner, first.event.clone()),
            envelope("wrong-recipient", Some(UserId(2)), stop.clone()),
            envelope(
                "wrong-draft",
                scope.owner,
                Event::GenerationStopped {
                    draft_id: if draft.id.get() == 1 { -1 } else { 1 },
                },
            ),
        ] {
            assert_eq!(inbox.ingest(e).await, Err(StoreError::Capacity));
        }
        let cancellation = envelope("stop", scope.owner, stop.clone());
        assert_eq!(
            inbox.ingest(cancellation.clone()).await.unwrap(),
            Admission::Accepted
        );
        assert_eq!(
            inbox.ingest(cancellation).await.unwrap(),
            Admission::Duplicate
        );
        assert_eq!(
            inbox
                .ingest(envelope("second-stop", scope.owner, stop.clone()))
                .await,
            Err(StoreError::Capacity)
        );

        inbox.release_claim(scope, claim.fence()).await.unwrap();
        let claim = inbox.claim(scope, ttl).await.unwrap().unwrap();
        let context = Context::from_claim(claim.clone(), CancellationToken::new());
        assert!(matches!(
            draft::Session::for_event(&engine, &context).await,
            Err(draft::Error::Store(StoreError::GenerationStopped))
        ));

        let mut final_intent = context.bind(Transition::update_current(Screen::text(
            "final",
            "must not send",
        )));
        final_intent.draft_id = Some(draft.id);
        assert!(matches!(
            engine
                .transition(scope, final_intent, Some(draft.generation), &context.cancel)
                .await,
            Err(EngineError::Store(StoreError::GenerationStopped))
        ));
        assert!(transport.messages(scope).unwrap().is_empty());
        inbox.complete(&claim).await.unwrap();
        for id in [&follower.id, &EventId("stop".into())] {
            let next = inbox.claim(scope, ttl).await.unwrap().unwrap();
            assert_eq!(&next.entry.envelope.id, id);
            inbox.complete(&next).await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn downsized_receipt_policy_does_not_reject_readmission_as_a_duplicate() {
        let store = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(
            store.clone(),
            InboxConfig {
                capacity_per_scope: 1,
                receipt_capacity: 2,
                ..Default::default()
            },
        )
        .unwrap();
        let first = event(1);
        let scope = &first.scope;
        let mut second = first.clone();
        second.id = EventId("second".into());
        let mut pending = first.clone();
        pending.id = EventId("pending".into());
        let ttl = Duration::from_secs(2);
        for e in [&first, &second] {
            assert_eq!(inbox.ingest(e.clone()).await.unwrap(), Admission::Accepted);
            let claim = inbox.claim(scope, ttl).await.unwrap().unwrap();
            inbox.complete(&claim).await.unwrap();
        }
        assert_eq!(inbox.ingest(pending).await.unwrap(), Admission::Accepted);
        let tighter = Inbox::new(
            store.clone(),
            InboxConfig {
                capacity_per_scope: 1,
                receipt_capacity: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let before = store.load_control(scope).await.unwrap();
        // The old receipt won't survive FIFO so this admission is new, and
        // must observe the full inbox without persisting retention changes.
        assert_eq!(
            tighter.ingest(first.clone()).await,
            Err(StoreError::Capacity)
        );
        assert_eq!(store.load_control(scope).await.unwrap(), before);
        assert_eq!(tighter.inspect(scope).await.unwrap().receipts.len(), 2);
        assert_eq!(tighter.ingest(second).await.unwrap(), Admission::Duplicate);
        let retained = tighter.inspect(scope).await.unwrap();
        assert_eq!(retained.receipts.len(), 1);
        assert_eq!(retained.receipts.back().unwrap().sequence, 1);
        let claim = tighter.claim(scope, ttl).await.unwrap().unwrap();
        tighter.complete(&claim).await.unwrap();
        assert_eq!(tighter.ingest(first).await.unwrap(), Admission::Accepted);
    }

    #[tokio::test]
    async fn memory_completion_exposes_an_obsolete_follower_without_losing_fifo() {
        let store = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let first = event(1);
        let scope = first.scope.clone();
        inbox.ingest(first).await.unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        schedule_due(&scheduler, &scope).await;
        inbox.discover(None, 2).await.unwrap();
        let mut last = event(1);
        last.id = EventId("last".into());
        inbox.ingest(last).await.unwrap();
        scheduler
            .cancel(&scope, JobId("discovery-job".into()))
            .await
            .unwrap();
        let ttl = Duration::from_secs(10);
        let first = inbox.claim(&scope, ttl).await.unwrap().unwrap();
        assert!(matches!(
            inbox.complete_fenced(&scope, first.fence()).await.unwrap(),
            FollowUp::Refresh
        ));
        let interim = store.load_control(&scope).await.unwrap().unwrap();
        let head = interim.inbox.head.unwrap();
        assert_eq!(head.sequence, first.entry.sequence + 1);
        assert!(!head.active);
        let next = inbox.claim(&scope, ttl).await.unwrap().unwrap();
        assert_eq!(next.entry.envelope.id.0, "last");
        assert_eq!(next.entry.sequence, first.entry.sequence + 2);
        let after = inbox.inspect(&scope).await.unwrap();
        assert_eq!(after.receipts.len(), 1);
        assert_eq!(
            after.receipts.back().unwrap().sequence,
            first.entry.sequence
        );
    }

    #[tokio::test(start_paused = true)]
    async fn settled_ids_can_be_readmitted_at_the_exact_age_cutoff_or_after_fifo_eviction() {
        let store = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(
            store,
            InboxConfig {
                receipt_capacity: 1,
                receipt_retention: Duration::from_millis(100),
                ..Default::default()
            },
        )
        .unwrap();
        let first = event(1);
        let mut second = first.clone();
        second.id = EventId("another".into());
        let scope = &first.scope;
        let ttl = Duration::from_secs(2);

        assert_eq!(
            inbox.ingest(first.clone()).await.unwrap(),
            Admission::Accepted
        );
        let claim = inbox.claim(scope, ttl).await.unwrap().unwrap();
        inbox.complete(&claim).await.unwrap();
        let snapshot = inbox.inspect(scope).await.unwrap();
        tokio::time::advance(Duration::from_millis(99)).await;
        assert_eq!(
            inbox.ingest(first.clone()).await.unwrap(),
            Admission::Duplicate
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(
            inbox.ingest(first.clone()).await.unwrap(),
            Admission::Accepted
        );
        let claim = inbox.claim(scope, ttl).await.unwrap().unwrap();
        assert_eq!(claim.entry.sequence, 1);
        inbox.complete(&claim).await.unwrap();

        assert_eq!(
            inbox.ingest(second.clone()).await.unwrap(),
            Admission::Accepted
        );
        let claim = inbox.claim(scope, ttl).await.unwrap().unwrap();
        inbox.complete(&claim).await.unwrap();
        assert_eq!(inbox.ingest(second).await.unwrap(), Admission::Duplicate);
        assert_eq!(
            inbox.ingest(first.clone()).await.unwrap(),
            Admission::Accepted
        );
        assert_eq!(snapshot.receipts.back().unwrap().sequence, 0);
        assert_eq!(
            inbox
                .inspect(scope)
                .await
                .unwrap()
                .receipts
                .back()
                .unwrap()
                .sequence,
            2
        );
    }

    #[tokio::test(start_paused = true)]
    async fn internal_events_and_schedules_fit_the_queued_archive_depth_bound() {
        let store = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();

        for (depth, fits) in [(120, true), (121, false)] {
            let payload = (0..depth).fold(serde_json::Value::Null, |value, _| {
                serde_json::Value::Array(vec![value])
            });
            let mut envelope = event(depth);
            let scope = envelope.scope.clone();
            let Event::Internal { payload: body, .. } = &mut envelope.event else {
                unreachable!();
            };
            *body = Arc::new(payload.clone());
            let admitted = inbox.ingest(envelope).await;
            let schedule = Schedule::once(JobId("job".into()), "job".into(), payload, 0);
            let scheduled = scheduler.schedule(&scope, schedule).await;
            if fits {
                assert_eq!(admitted.unwrap(), Admission::Accepted);
                scheduled.unwrap();
                let (candidates, _) = inbox.discover(None, 1).await.unwrap();
                assert_eq!(candidates[0].scope, scope);
                let queued = inbox.inspect(&scope).await.unwrap();
                assert!(queued.queue.iter().any(|entry| entry.job.is_some()));
            } else {
                assert!(matches!(admitted, Err(StoreError::Invalid(_))));
                assert!(matches!(scheduled, Err(StoreError::Invalid(_))));
                assert!(store.load(&scope).await.unwrap().is_none());
            }
        }

        #[cfg(feature = "archive")]
        {
            let config = crate::store::archive::Config::default();
            let cancel = CancellationToken::new();
            let mut archive = Vec::new();
            crate::store::archive::export(store.as_ref(), &mut archive, &config, &cancel)
                .await
                .unwrap();
            let manifest = crate::store::archive::verify(archive.as_slice(), &config, &cancel)
                .await
                .unwrap();
            assert_eq!(manifest.records, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn schedule_uses_binary_limit_and_shares_payload_with_a_claimed_occurrence() {
        use crate::scheduler::{Limits, Status, WireSchedule};

        let store = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(store, Default::default()).unwrap();
        let scope = event(1).scope;
        // Control characters take six bytes each in JSON but one each in MessagePack.
        let schedule = Schedule::once(
            JobId("payload".into()),
            "payload".into(),
            serde_json::Value::String("\0".repeat(256)),
            0,
        );
        let size =
            crate::codec::binary::serialized_size(&WireSchedule(&schedule), usize::MAX).unwrap();
        let job = schedule.id.clone();
        let payload = Arc::clone(&schedule.payload);
        let scheduler = Scheduler::new(
            inbox.clone(),
            Limits {
                max_job_bytes: size - 1,
                ..Limits::default()
            },
        )
        .unwrap();
        assert!(matches!(
            scheduler.schedule(&scope, schedule.clone()).await,
            Err(StoreError::Invalid(_))
        ));
        assert_eq!(scheduler.status(&scope, &job).await.unwrap(), None);
        let scheduler = Scheduler::new(
            inbox.clone(),
            Limits {
                max_job_bytes: size,
                ..Limits::default()
            },
        )
        .unwrap();
        scheduler.schedule(&scope, schedule).await.unwrap();
        assert_eq!(
            scheduler.status(&scope, &job).await.unwrap(),
            Some(Status::Scheduled { due_at_ms: 0 })
        );
        let (candidates, _) = inbox.discover(None, 1).await.unwrap();
        assert_eq!(candidates[0].scope, scope);
        let claim = inbox
            .claim(&scope, Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        let Event::Internal {
            payload: claimed, ..
        } = &claim.entry.envelope.event
        else {
            panic!("scheduler did not admit an internal event");
        };
        assert!(Arc::ptr_eq(claimed, &payload));
        assert_eq!(
            scheduler.status(&scope, &job).await.unwrap(),
            Some(Status::Running { attempt: 1 })
        );
        inbox.complete(&claim).await.unwrap();
        assert_eq!(
            scheduler.status(&scope, &job).await.unwrap(),
            Some(Status::Complete { completed: 1 })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_inbox_lease_can_be_released_but_not_extended_by_storage_cas() {
        let store = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        let scope = event(1).scope;
        let job = JobId("cancelled".into());
        scheduler
            .schedule(
                &scope,
                Schedule::once(job.clone(), "job".into(), serde_json::Value::Null, 0),
            )
            .await
            .unwrap();
        inbox.discover(None, 1).await.unwrap();
        let claim = inbox
            .claim(&scope, Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        scheduler.cancel(&scope, job).await.unwrap();
        let expected = store.load_control(&scope).await.unwrap().unwrap();
        let mut next = expected;
        next.version += 1;
        next.inbox.lease.as_mut().unwrap().expires_at_ms += 1;
        assert!(matches!(
            store
                .compare_exchange_lease(&scope, expected, next, None)
                .await,
            Err(StoreError::Invalid(_))
        ));
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
        inbox.release_claim(&scope, claim.fence()).await.unwrap();
        let (candidates, _) = inbox.discover(None, 1).await.unwrap();
        assert!(candidates.is_empty());
        assert!(inbox.inspect(&scope).await.unwrap().queue.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_continuation_excludes_tasks_due_after_first_page() {
        let inbox = Inbox::new(Arc::new(MemoryStore::default()), Default::default()).unwrap();
        let future = event(2);
        let scope = future.scope.clone();
        inbox.ingest(future).await.unwrap();
        let claim = inbox
            .claim(&scope, Duration::from_secs(20))
            .await
            .unwrap()
            .unwrap();
        inbox
            .fail(
                &claim,
                "retry",
                Some(RetrySchedule::After(Duration::from_secs(1))),
            )
            .await
            .unwrap();
        let immediate = event(1);
        let immediate_scope = immediate.scope.clone();
        inbox.ingest(immediate).await.unwrap();

        let (initial, cursor) = inbox.discover(None, 1).await.unwrap();
        assert_eq!(initial[0].scope, immediate_scope);
        let cursor = cursor.unwrap();
        tokio::time::advance(Duration::from_secs(2)).await;
        let (continuation, next) = inbox.discover(Some(&cursor), 1).await.unwrap();
        assert!(continuation.is_empty() && next.is_none());
        assert!(
            inbox
                .next_indexed_deadline(cursor.cutoff_ms)
                .await
                .unwrap()
                .is_some_and(|at| at <= inbox.now())
        );
        let (fresh, _) = inbox.discover(None, 3).await.unwrap();
        assert_eq!(
            fresh
                .into_iter()
                .map(|candidate| candidate.scope)
                .collect::<Vec<_>>(),
            [immediate_scope, scope]
        );
    }

    #[tokio::test]
    async fn deadline_probe_excludes_the_cutoff_and_includes_the_last_millisecond() {
        let inbox = Inbox::new(Arc::new(MemoryStore::default()), Default::default()).unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        for (user, due) in [(1, u64::MAX - 1), (2, u64::MAX)] {
            scheduler
                .schedule(
                    &Scope::private(BotId(1), UserId(user)),
                    Schedule::once(
                        JobId("job".into()),
                        "job".into(),
                        serde_json::Value::Null,
                        due,
                    ),
                )
                .await
                .unwrap();
        }
        for (cutoff, deadline) in [
            (u64::MAX - 2, Some(u64::MAX - 1)),
            (u64::MAX - 1, Some(u64::MAX)),
            (u64::MAX, None),
        ] {
            assert_eq!(inbox.next_indexed_deadline(cutoff).await.unwrap(), deadline);
        }
    }

    #[derive(Default)]
    struct ScanGate {
        arm: std::sync::atomic::AtomicBool,
        continuation_only: bool,
        probe_only: bool,
        sampled: Notify,
        resume: Notify,
    }

    #[derive(Default)]
    struct DispatchedWriteGate {
        dispatched: Notify,
        resume: Notify,
        committed: Notify,
    }

    impl DispatchedWriteGate {
        async fn dispatch(
            self: Arc<Self>,
            write: impl Future<Output = Result<bool, StoreError>> + Send + 'static,
        ) -> Result<bool, StoreError> {
            tokio::spawn(async move {
                self.dispatched.notify_one();
                self.resume.notified().await;
                let result = write.await;
                self.committed.notify_one();
                result
            })
            .await
            .expect("independently dispatched write")
        }
    }

    #[derive(Clone, Copy)]
    enum StateWriteFault {
        Abort,
        LoseAck,
    }

    #[derive(Default)]
    struct LimitedStore {
        inner: Arc<MemoryStore>,
        max_inboxes: Option<usize>,
        max_states: Option<usize>,
        state_batch_elapsed: Duration,
        corrupt_state_batch_scope: Mutex<Option<Scope>>,
        missing_state_batch_scope: Mutex<Option<Scope>>,
        inbox_batch_delay: Duration,
        inbox_batch_error: Mutex<Option<StoreError>>,
        #[cfg(feature = "archive")]
        archive_batch_errors: Mutex<VecDeque<(StoreError, Duration)>>,
        #[cfg(feature = "archive")]
        archive_write_errors: Mutex<VecDeque<(StoreError, Duration)>>,
        max_inbox_bytes: Option<usize>,
        inbox_ack_error: Mutex<Option<StoreError>>,
        admission_write_gate: Mutex<Option<Arc<DispatchedWriteGate>>>,
        state_write_gate: Mutex<Option<Arc<DispatchedWriteGate>>>,
        state_write_fault: Mutex<Option<StateWriteFault>>,
        settlement_write_gate: Mutex<Option<Arc<DispatchedWriteGate>>>,
        reject_one_settlement: std::sync::atomic::AtomicBool,
        fenced_write_gate: Mutex<Option<Arc<ScanGate>>>,
        control_read_gate: Mutex<Option<Arc<ScanGate>>>,
        state_read_gate: Mutex<Option<(Scope, Arc<ScanGate>)>>,
        inbox_read_gate: Mutex<Option<Arc<ScanGate>>>,
        claim_read_gate: Mutex<Option<Arc<ScanGate>>>,
        reject_record_reads: std::sync::atomic::AtomicBool,
        reject_record_writes: std::sync::atomic::AtomicBool,
        write_ack_gate: Mutex<Option<Arc<ScanGate>>>,
        state_write_ack_elapsed: Mutex<Option<Duration>>,
        ready_traversals: AtomicUsize,
        probe_errors: Mutex<VecDeque<(StoreError, Duration)>>,
        ready_scan_error: Mutex<Option<StoreError>>,
        large_scope: Option<Scope>,
        inbox_batch_sizes: Mutex<Vec<usize>>,
        gate: ScanGate,
    }

    impl LimitedStore {
        async fn pause_fenced_write(&self, deadline: Option<WriteDeadline>) {
            if deadline.is_some() {
                Self::pause_at(&self.fenced_write_gate).await;
            }
        }

        async fn pause_at(slot: &Mutex<Option<Arc<ScanGate>>>) {
            let gate = slot.lock().unwrap().take();
            Self::pause(gate).await;
        }

        async fn pause(gate: Option<Arc<ScanGate>>) {
            if let Some(gate) = gate {
                gate.sampled.notify_one();
                gate.resume.notified().await;
            }
        }

        fn check_inbox_size(&self, partition: &Partition) -> Result<(), StoreError> {
            if let Some(max) = self.max_inbox_bytes {
                use crate::codec::binary::{Error, serialized_size};

                match serialized_size(partition, max) {
                    Ok(_) => {}
                    Err(Error::Capacity) => return Err(StoreError::RecordCapacity),
                    Err(error) => panic!("could not measure test inbox: {error:?}"),
                }
            }
            Ok(())
        }
    }

    #[async_trait]
    impl Store for LimitedStore {
        async fn load(&self, scope: &Scope) -> Result<Option<Record>, StoreError> {
            if self.reject_record_reads.load(Ordering::Relaxed) {
                return Err(StoreError::Unavailable("record bodies unavailable".into()));
            }
            self.inner.load(scope).await
        }

        async fn load_if_changed(
            &self,
            scope: &Scope,
            known: Option<u64>,
        ) -> Result<RecordUpdate, StoreError> {
            let update = self.inner.load_if_changed(scope, known).await?;
            if matches!(update, RecordUpdate::Changed(Some(_)))
                && self.reject_record_reads.load(Ordering::Relaxed)
            {
                return Err(StoreError::Unavailable("record bodies unavailable".into()));
            }
            Ok(update)
        }
        async fn load_batch(&self, scopes: &[Scope]) -> Result<Vec<Option<Record>>, StoreError> {
            if self.reject_record_reads.load(Ordering::Relaxed) {
                return Err(StoreError::Unavailable("record bodies unavailable".into()));
            }
            #[cfg(feature = "archive")]
            {
                let fault = self.archive_batch_errors.lock().unwrap().pop_front();
                if let Some((error, elapsed)) = fault {
                    if !elapsed.is_zero() {
                        advance_in_this_poll(elapsed).await;
                    }
                    return Err(error);
                }
            }
            self.inner.load_batch(scopes).await
        }
        async fn load_control(&self, scope: &Scope) -> Result<Option<RecordControl>, StoreError> {
            Self::pause_at(&self.control_read_gate).await;
            self.inner.load_control(scope).await
        }
        async fn load_handoff(
            &self,
            scope: &Scope,
        ) -> Result<Option<crate::store::HandoffRow>, StoreError> {
            self.inner.load_handoff(scope).await
        }
        async fn load_handoff_destination(
            &self,
            scope: &Scope,
            revision: Option<u64>,
            additional_jobs: usize,
            now_ms: u64,
        ) -> Result<Option<crate::store::HandoffDestinationRow>, StoreError> {
            self.inner
                .load_handoff_destination(scope, revision, additional_jobs, now_ms)
                .await
        }
        async fn compare_exchange_handoff_install(
            &self,
            scope: &Scope,
            expected: &crate::store::HandoffRow,
            state: crate::store::State,
            inbox: Option<Partition>,
            handoff: crate::lifecycle::handoff::Metadata,
            deadline: Option<WriteDeadline>,
        ) -> Result<bool, StoreError> {
            if let Some(inbox) = &inbox {
                self.check_inbox_size(inbox)?;
            }
            self.inner
                .compare_exchange_handoff_install(scope, expected, state, inbox, handoff, deadline)
                .await
        }
        async fn compare_exchange_handoff(
            &self,
            scope: &Scope,
            expected: &crate::store::HandoffRow,
            handoff: crate::lifecycle::handoff::Metadata,
            deadline: Option<WriteDeadline>,
        ) -> Result<Option<RecordControl>, StoreError> {
            self.inner
                .compare_exchange_handoff(scope, expected, handoff, deadline)
                .await
        }
        async fn load_state(&self, scope: &Scope) -> Result<Option<StateRow>, StoreError> {
            let gate = self
                .state_read_gate
                .lock()
                .unwrap()
                .take_if(|(target, _)| target == scope)
                .map(|(_, gate)| gate);
            Self::pause(gate).await;
            self.inner.load_state(scope).await
        }
        async fn load_states(&self, scopes: &[Scope]) -> Result<Vec<Option<StateRow>>, StoreError> {
            if self
                .corrupt_state_batch_scope
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|scope| scopes.contains(scope))
            {
                return Err(StoreError::Corrupt("state batch metadata disagrees".into()));
            }
            if self.max_states.is_some_and(|max| scopes.len() > max) {
                return Err(StoreError::BatchCapacity);
            }
            if !self.state_batch_elapsed.is_zero() {
                advance_in_this_poll(self.state_batch_elapsed).await;
            }
            let mut rows = self.inner.load_states(scopes).await?;
            if let Some(missing) = self.missing_state_batch_scope.lock().unwrap().as_ref() {
                for (scope, row) in scopes.iter().zip(&mut rows) {
                    if scope == missing {
                        *row = None;
                    }
                }
            }
            Ok(rows)
        }
        async fn load_inboxes(
            &self,
            scopes: &[Scope],
        ) -> Result<Vec<Option<InboxRow>>, StoreError> {
            Self::pause_at(&self.inbox_read_gate).await;
            if let Some(error) = self.inbox_batch_error.lock().unwrap().take() {
                return Err(error);
            }
            if self.max_inboxes.is_some() || self.large_scope.is_some() {
                self.inbox_batch_sizes.lock().unwrap().push(scopes.len());
            }
            if !self.inbox_batch_delay.is_zero() {
                tokio::time::sleep(self.inbox_batch_delay).await;
            }
            if scopes.len() > 1
                && self
                    .large_scope
                    .as_ref()
                    .is_some_and(|large| scopes.contains(large))
            {
                return Err(StoreError::BatchCapacity);
            }
            if self.max_inboxes.is_some_and(|max| scopes.len() > max) {
                return Err(StoreError::BatchCapacity);
            }
            self.inner.load_inboxes(scopes).await
        }
        async fn load_inbox_head(
            &self,
            scope: &Scope,
            now_ms: u64,
            max_attempts: Option<u32>,
            budget: StorageBudget,
        ) -> Result<Option<crate::store::InboxHeadRow>, StoreError> {
            Self::pause_at(&self.claim_read_gate).await;
            self.inner
                .load_inbox_head(scope, now_ms, max_attempts, budget)
                .await
        }
        async fn load_retired_inbox(
            &self,
            scope: &Scope,
            handoff: OperationId,
        ) -> Result<(InboxRow, crate::lifecycle::handoff::Receipt), StoreError> {
            self.inner.load_retired_inbox(scope, handoff).await
        }
        async fn compare_exchange_lease(
            &self,
            scope: &Scope,
            expected: RecordControl,
            next: RecordControl,
            deadline: Option<WriteDeadline>,
        ) -> Result<bool, StoreError> {
            self.pause_fenced_write(deadline).await;
            let written = self
                .inner
                .compare_exchange_lease(scope, expected, next, deadline)
                .await?;
            if written && next.inbox.fence != expected.inbox.fence {
                Self::pause_at(&self.write_ack_gate).await;
                if let Some(error) = self.inbox_ack_error.lock().unwrap().take() {
                    return Err(error);
                }
            }
            Ok(written)
        }
        async fn compare_exchange_state(
            &self,
            scope: &Scope,
            expected: RecordControl,
            next: &StateRow,
            inbox: Option<&Partition>,
            deadline: Option<WriteDeadline>,
        ) -> Result<bool, StoreError> {
            if let Some(inbox) = inbox {
                self.check_inbox_size(inbox)?;
            }
            self.pause_fenced_write(deadline).await;
            let fault = self.state_write_fault.lock().unwrap().take();
            if matches!(fault, Some(StateWriteFault::Abort)) {
                return Err(StoreError::Conflict);
            }
            let gate = self.state_write_gate.lock().unwrap().take();
            let written = if let Some(gate) = gate {
                let inner = self.inner.clone();
                let scope = scope.clone();
                let next = next.clone();
                let inbox = inbox.cloned();
                gate.dispatch(async move {
                    inner
                        .compare_exchange_state(&scope, expected, &next, inbox.as_ref(), deadline)
                        .await
                })
                .await?
            } else {
                self.inner
                    .compare_exchange_state(scope, expected, next, inbox, deadline)
                    .await?
            };
            if written {
                if matches!(fault, Some(StateWriteFault::LoseAck)) {
                    return Err(StoreError::Unavailable(
                        "state write acknowledgement lost".into(),
                    ));
                }
                Self::pause_at(&self.write_ack_gate).await;
                let elapsed = self.state_write_ack_elapsed.lock().unwrap().take();
                if let Some(elapsed) = elapsed {
                    advance_in_this_poll(elapsed).await;
                }
            }
            Ok(written)
        }
        async fn compare_exchange_inbox(
            &self,
            scope: &Scope,
            expected: RecordControl,
            inbox: &Partition,
            deadline: Option<WriteDeadline>,
        ) -> Result<bool, StoreError> {
            self.check_inbox_size(inbox)?;
            self.pause_fenced_write(deadline).await;
            let gate = if expected.inbox.lease.is_some() && inbox.lease.is_none() {
                if self.reject_one_settlement.swap(false, Ordering::Relaxed) {
                    return Err(StoreError::Conflict);
                }
                self.settlement_write_gate.lock().unwrap().take()
            } else {
                None
            };
            let written = if let Some(gate) = gate {
                let inner = self.inner.clone();
                let scope = scope.clone();
                let inbox = inbox.clone();
                gate.dispatch(async move {
                    inner
                        .compare_exchange_inbox(&scope, expected, &inbox, deadline)
                        .await
                })
                .await?
            } else {
                self.inner
                    .compare_exchange_inbox(scope, expected, inbox, deadline)
                    .await?
            };
            if written {
                Self::pause_at(&self.write_ack_gate).await;
                if let Some(error) = self.inbox_ack_error.lock().unwrap().take() {
                    return Err(error);
                }
            }
            Ok(written)
        }
        async fn compare_exchange(
            &self,
            scope: &Scope,
            expected: Option<RecordControl>,
            next: &Record,
            deadline: Option<WriteDeadline>,
        ) -> Result<bool, StoreError> {
            if self.reject_record_writes.load(Ordering::Relaxed) {
                return Err(StoreError::Unavailable(
                    "whole-record writes unavailable".into(),
                ));
            }
            #[cfg(feature = "archive")]
            {
                let fault = self.archive_write_errors.lock().unwrap().pop_front();
                if let Some((error, elapsed)) = fault {
                    if !elapsed.is_zero() {
                        advance_in_this_poll(elapsed).await;
                    }
                    return Err(error);
                }
            }
            self.check_inbox_size(&next.inbox)?;
            self.pause_fenced_write(deadline).await;
            let gate = self.admission_write_gate.lock().unwrap().take();
            let written = if let Some(gate) = gate {
                let inner = self.inner.clone();
                let scope = scope.clone();
                let next = next.clone();
                gate.dispatch(async move {
                    inner
                        .compare_exchange(&scope, expected, &next, deadline)
                        .await
                })
                .await?
            } else {
                self.inner
                    .compare_exchange(scope, expected, next, deadline)
                    .await?
            };
            if written {
                Self::pause_at(&self.write_ack_gate).await;
            }
            Ok(written)
        }
        async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Page, StoreError> {
            self.inner.scan(after, limit).await
        }
        async fn scan_ready(
            &self,
            after: Option<&ReadyCursor>,
            now_ms: u64,
            limit: usize,
        ) -> Result<ReadyPage, StoreError> {
            if after.is_none() {
                self.ready_traversals.fetch_add(1, Ordering::Relaxed);
            }
            if after.is_some_and(|cursor| cursor.scope_key().is_none()) {
                let error = self.probe_errors.lock().unwrap().pop_front();
                if let Some((error, elapsed)) = error {
                    if !elapsed.is_zero() {
                        advance_in_this_poll(elapsed).await;
                    }
                    return Err(error);
                }
            } else if let Some(error) = self.ready_scan_error.lock().unwrap().take() {
                return Err(error);
            }
            let page = self.inner.scan_ready(after, now_ms, limit).await?;
            if self.gate.probe_only && after.is_none() {
                tokio::time::advance(Duration::from_millis(1)).await;
            }
            if (!self.gate.continuation_only || after.is_some())
                && (!self.gate.probe_only
                    || after.is_some_and(|cursor| cursor.scope_key().is_none()))
                && self
                    .gate
                    .arm
                    .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                self.gate.sampled.notify_one();
                self.gate.resume.notified().await;
            }
            Ok(page)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn expired_grants_do_not_spend_attempts_unless_a_successor_has_taken_over() {
        for (applied, superseded) in [(false, false), (true, false), (true, true)] {
            let store = Arc::new(LimitedStore::default());
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let envelope = event(1);
            let scope = envelope.scope.clone();
            inbox.ingest(envelope).await.unwrap();
            let gate = Arc::new(ScanGate::default());
            let slot = if applied {
                &store.write_ack_gate
            } else {
                &store.fenced_write_gate
            };
            *slot.lock().unwrap() = Some(gate.clone());
            let mut first = {
                let inbox = inbox.clone();
                let scope = scope.clone();
                tokio::spawn(async move { inbox.claim(&scope, Duration::from_millis(100)).await })
            };
            tokio::select! {
                _ = gate.sampled.notified() => {}
                result = &mut first => panic!("claim completed before its gate: {result:?}"),
            }
            let parked = store.load(&scope).await.unwrap().unwrap();
            assert_eq!(parked.inbox.head_attempts, u32::from(applied));
            assert_eq!(parked.inbox.lease.is_some(), applied);
            tokio::time::advance(Duration::from_millis(110)).await;
            let successor = if superseded {
                inbox.claim(&scope, Duration::from_secs(1)).await.unwrap()
            } else {
                None
            };
            gate.resume.notify_one();
            assert!(matches!(first.await.unwrap(), Err(StoreError::LeaseLost)));
            let current = store.load(&scope).await.unwrap().unwrap();
            if let Some(successor) = successor {
                assert_eq!(current.inbox.lease.unwrap().token, successor.token);
                assert_eq!(current.inbox.head_attempts, 2);
            } else {
                assert!(current.inbox.lease.is_none());
                assert_eq!(current.inbox.fence, parked.inbox.fence);
                // An expired grant must not force a hold at the attempt cap.
                let next = inbox
                    .claim_for_runtime(&scope, Duration::from_secs(1), 1)
                    .await
                    .unwrap();
                let ClaimOutcome::Claimed((next, _)) = next else {
                    panic!("the first usable attempt was held or unavailable");
                };
                assert_eq!(next.attempt, 1);
                assert_eq!(next.token.fence, parked.inbox.fence + 1);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn refund_queued_behind_expiry_can_still_release_the_unstarted_attempt() {
        let store = Arc::new(LimitedStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let envelope = event(1);
        let scope = envelope.scope.clone();
        inbox.ingest(envelope).await.unwrap();
        let unstarted = inbox
            .claim(&scope, Duration::from_millis(100))
            .await
            .unwrap()
            .unwrap();
        let error = StoreError::Unavailable("full inbox read unavailable".into());
        *store.inbox_batch_error.lock().unwrap() = Some(error.clone());
        let gate = Arc::new(ScanGate::default());
        *store.fenced_write_gate.lock().unwrap() = Some(gate.clone());
        let mut refund = {
            let scope = scope.clone();
            let inbox = inbox.clone();
            tokio::spawn(async move {
                inbox
                    .refund_unstarted_claim(&scope, unstarted.fence())
                    .await
            })
        };
        tokio::select! {
            _ = gate.sampled.notified() => {}
            result = &mut refund => panic!("refund did not reach the store: {result:?}"),
        }
        tokio::time::advance(Duration::from_millis(110)).await;
        gate.resume.notify_one();
        refund.await.unwrap().unwrap();
        assert!(matches!(inbox.inspect(&scope).await, Err(actual) if actual == error));

        let next = inbox
            .claim_for_runtime(&scope, Duration::from_secs(1), 1)
            .await
            .unwrap();
        let ClaimOutcome::Claimed((next, _)) = next else {
            panic!("the refunded attempt reached the hold limit");
        };
        assert_eq!(next.attempt, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn backend_time_reports_a_live_claim_as_unavailable_without_spending_an_attempt() {
        let fast_clock = Clock::new();
        tokio::time::advance(Duration::from_secs(120)).await;
        let store = Arc::new(MemoryStore::default());
        let owner = Inbox::new(store.clone(), Default::default()).unwrap();
        let mut contender = Inbox::new(store.clone(), Default::default()).unwrap();
        contender.clock = fast_clock;
        let envelope = event(1);
        let scope = envelope.scope.clone();
        owner.ingest(envelope).await.unwrap();
        let live = owner
            .claim(&scope, Duration::from_secs(60))
            .await
            .unwrap()
            .unwrap();
        let expected = store.load_control(&scope).await.unwrap().unwrap();
        assert!(contender.now() >= expected.inbox.lease.unwrap().expires_at_ms);
        assert!(
            contender
                .claim(&scope, Duration::from_secs(60))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
        owner.complete(&live).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn backend_time_prevents_claiming_a_delayed_head_early() {
        let fast_clock = Clock::new();
        tokio::time::advance(Duration::from_secs(120)).await;
        let store = Arc::new(MemoryStore::default());
        let mut owner = Inbox::new(store.clone(), Default::default()).unwrap();
        owner.clock = store.clock_for_test().clone();
        let mut claimant = Inbox::new(store.clone(), Default::default()).unwrap();
        claimant.clock = fast_clock;
        let envelope = event(1);
        let scope = envelope.scope.clone();
        owner.ingest(envelope).await.unwrap();
        let claim = owner
            .claim(&scope, Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        let mut delayed = store.load(&scope).await.unwrap().unwrap().inbox;
        let before = store.load_control(&scope).await.unwrap().unwrap();
        let due = owner.now() + 60_000;
        delayed.lease = None;
        delayed.queue[0].not_before_ms = due;
        let deadline =
            WriteDeadline::from_clock(&owner.clock, before.inbox.lease.unwrap().expires_at_ms)
                .unwrap();
        assert!(
            store
                .compare_exchange_inbox(&scope, before, &delayed, Some(deadline))
                .await
                .unwrap()
        );
        let before = store.load_control(&scope).await.unwrap().unwrap();
        assert!(claimant.now() > due);
        assert!(
            claimant
                .claim(&scope, Duration::from_secs(10))
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            claimant
                .claim_for_runtime(&scope, Duration::from_secs(10), 1)
                .await
                .unwrap(),
            ClaimOutcome::Unavailable { .. }
        ));
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(before));
        tokio::time::advance(Duration::from_secs(60)).await;
        let resumed = owner
            .claim(&scope, Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.entry.sequence, claim.entry.sequence);
        assert_eq!(resumed.attempt, 2);
        owner.release_claim(&scope, resumed.fence()).await.unwrap();
        assert!(matches!(
            owner.claim_for_runtime(&scope, Duration::from_secs(10), 2).await.unwrap(),
            ClaimOutcome::AttemptLimit { sequence, attempts: 2, .. } if sequence == resumed.entry.sequence
        ));
        let held = owner.inspect(&scope).await.unwrap();
        assert_eq!(held.queue[0].status, EntryStatus::Held);
        assert!(held.lease.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_claim_retries_when_its_snapshot_crosses_the_retry_deadline() {
        let store = Arc::new(LimitedStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let envelope = event(1);
        let scope = envelope.scope.clone();
        inbox.ingest(envelope).await.unwrap();
        let ttl = Duration::from_secs(10);
        let initial = inbox.claim(&scope, ttl).await.unwrap().unwrap();
        inbox
            .fail(
                &initial,
                "retry later",
                Some(RetrySchedule::After(Duration::from_secs(1))),
            )
            .await
            .unwrap();

        let gate = Arc::new(ScanGate::default());
        *store.claim_read_gate.lock().unwrap() = Some(gate.clone());
        let claim = inbox.claim(&scope, ttl);
        tokio::pin!(claim);
        tokio::select! {
            _ = gate.sampled.notified() => {}
            _ = &mut claim => panic!("claim returned before the read was released"),
        }
        tokio::time::advance(Duration::from_millis(1_001)).await;
        gate.resume.notify_one();
        let retried = claim.await.unwrap().unwrap();
        assert_eq!(retried.entry.sequence, initial.entry.sequence);
        assert_eq!(retried.attempt, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_claim_prunes_an_inactive_head_when_its_lease_expires_during_the_read() {
        let store = Arc::new(LimitedStore::default());
        let mut inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        inbox.clock = store.inner.clock_for_test().clone();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        let follower = event(1);
        let scope = follower.scope.clone();
        let ttl = Duration::from_secs(1);
        schedule_due(&scheduler, &scope).await;
        inbox.discover(None, 8).await.unwrap();
        let first = inbox.claim(&scope, ttl).await.unwrap().unwrap();
        let job = first.entry.job.as_ref().unwrap().id.clone();
        inbox.ingest(follower).await.unwrap();
        scheduler.cancel(&scope, job).await.unwrap();
        let expiry = store
            .load_control(&scope)
            .await
            .unwrap()
            .unwrap()
            .inbox
            .lease
            .unwrap()
            .expires_at_ms;

        let gate = Arc::new(ScanGate::default());
        *store.claim_read_gate.lock().unwrap() = Some(gate.clone());
        let claim = inbox.claim(&scope, ttl);
        tokio::pin!(claim);
        tokio::select! {
            _ = gate.sampled.notified() => {}
            _ = &mut claim => panic!("claim returned before the read was released"),
        }
        // The lease deadline rounds the absolute target up to a millisecond.
        tokio::time::advance(Duration::from_millis(expiry - inbox.now())).await;
        gate.resume.notify_one();
        let next = claim.await.unwrap().unwrap();
        assert!(next.entry.job.is_none());
        assert_eq!(next.entry.sequence, first.entry.sequence + 1);
        assert_eq!(next.attempt, 1);
        assert!(matches!(
            inbox.complete(&first).await,
            Err(StoreError::LeaseLost)
        ));
    }

    #[tokio::test]
    async fn claiming_and_renewing_work_when_full_inbox_io_is_unavailable() {
        let store = Arc::new(LimitedStore {
            max_inbox_bytes: Some(0),
            ..Default::default()
        });
        let envelope = event(1);
        let scope = envelope.scope.clone();
        Inbox::new(store.inner.clone(), Default::default())
            .unwrap()
            .ingest(envelope)
            .await
            .unwrap();
        let before = store.inner.pin_inbox(&scope).unwrap().unwrap();
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let error = StoreError::Unavailable("full inbox read unavailable".into());
        *store.inbox_batch_error.lock().unwrap() = Some(error.clone());
        let claim = inbox
            .claim(&scope, Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        inbox.renew(&claim, Duration::from_secs(20)).await.unwrap();
        assert!(matches!(inbox.inspect(&scope).await, Err(actual) if actual == error));
        let current = store.load(&scope).await.unwrap().unwrap();
        assert_eq!(current.inbox.lease.unwrap().token, claim.token);
        assert_eq!(current.inbox.head_attempts, 1);
        assert!(before.view().lease.is_none());
        assert_eq!(before.view().head_attempts, 0);

        let claimed = store.inner.pin_inbox(&scope).unwrap().unwrap();
        inbox
            .refund_unstarted_claim(&scope, claim.fence())
            .await
            .unwrap();
        let refunded = inbox.inspect(&scope).await.unwrap();
        assert!(refunded.lease.is_none());
        assert_eq!(refunded.head_attempts, 0);
        assert_eq!(refunded.queue[0].sequence, claim.entry.sequence);
        assert_eq!(claimed.view().lease.unwrap().token, claim.token);
        assert_eq!(claimed.view().head_attempts, 1);
        assert_eq!(
            inbox
                .claim(&scope, Duration::from_secs(10))
                .await
                .unwrap()
                .unwrap()
                .attempt,
            1
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_attempt_limit_decision_retries_if_the_head_snapshot_changes() {
        let store = Arc::new(LimitedStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let envelope = event(1);
        let scope = envelope.scope.clone();
        inbox.ingest(envelope).await.unwrap();
        let first = inbox
            .claim(&scope, Duration::from_millis(100))
            .await
            .unwrap()
            .unwrap();
        tokio::time::advance(Duration::from_millis(110)).await;

        let gate = Arc::new(ScanGate::default());
        *store.inbox_read_gate.lock().unwrap() = Some(gate.clone());
        let mut limited = {
            let inbox = inbox.clone();
            let scope = scope.clone();
            tokio::spawn(async move {
                inbox
                    .claim_for_runtime(&scope, Duration::from_secs(1), 1)
                    .await
            })
        };
        tokio::select! {
            _ = gate.sampled.notified() => {}
            _ = &mut limited => panic!("attempt policy did not inspect the full inbox"),
        }
        let successor = inbox
            .claim(&scope, Duration::from_secs(2))
            .await
            .unwrap()
            .unwrap();
        gate.resume.notify_one();
        assert!(matches!(
            limited.await.unwrap().unwrap(),
            ClaimOutcome::Unavailable { .. }
        ));
        assert_eq!(successor.entry.sequence, first.entry.sequence);
        assert_eq!(successor.attempt, 2);
        inbox.complete(&successor).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn expired_inbox_authority_cannot_renew_complete_hold_or_release() {
        for operation in 0..4 {
            let store = Arc::new(LimitedStore::default());
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let envelope = event(1);
            let scope = envelope.scope.clone();
            inbox.ingest(envelope).await.unwrap();
            let claim = inbox
                .claim(&scope, Duration::from_millis(100))
                .await
                .unwrap()
                .unwrap();
            let expected = store.load_control(&scope).await.unwrap().unwrap();
            let expires = inbox
                .lease_deadline(expected.inbox.lease.unwrap().expires_at_ms)
                .unwrap();
            let gate = Arc::new(ScanGate::default());
            *store.fenced_write_gate.lock().unwrap() = Some(gate.clone());
            let mut pending = {
                let inbox = inbox.clone();
                let scope = scope.clone();
                tokio::spawn(async move {
                    match operation {
                        0 => inbox.renew(&claim, Duration::from_secs(1)).await,
                        1 => inbox.complete(&claim).await,
                        2 => inbox.fail(&claim, "late handler", None).await,
                        _ => inbox.release_claim(&scope, claim.fence()).await,
                    }
                })
            };
            tokio::select! {
                _ = gate.sampled.notified() => {}
                result = &mut pending => panic!("write did not reach the gate: {result:?}"),
            }
            tokio::time::advance(expires.saturating_duration_since(Instant::now())).await;
            gate.resume.notify_one();

            assert_eq!(pending.await.unwrap(), Err(StoreError::LeaseLost));
            let current = store.load(&scope).await.unwrap().unwrap();
            assert_eq!(current.control(), expected);
            assert!(current.inbox.receipts.is_empty());
            assert_eq!(current.inbox.queue[0].status, EntryStatus::Ready);
            assert!(current.inbox.queue[0].last_error.is_none());
            // The old caller cutoff is exact; a new grant must also await
            // the backend's independently anchored clock.
            let store_expiry = store
                .inner
                .clock_for_test()
                .instant_at_ms(expected.inbox.lease.unwrap().expires_at_ms)
                .unwrap();
            tokio::time::advance(store_expiry.saturating_duration_since(Instant::now())).await;
            let reclaimed = inbox
                .claim(&scope, Duration::from_secs(1))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(reclaimed.token.fence, expected.inbox.fence + 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn late_render_claim_acknowledgement_does_not_authorize_work() {
        enum ClaimKind {
            Lease,
            State,
            Render,
        }
        for kind in [ClaimKind::Lease, ClaimKind::State, ClaimKind::Render] {
            let store = Arc::new(LimitedStore::default());
            let repository = Repository::new(store.clone());
            let scope = Scope::private(BotId(1), UserId(1));
            let owner = Uuid::from_u128(1);
            let gate = Arc::new(ScanGate::default());
            *store.write_ack_gate.lock().unwrap() = Some(gate.clone());
            let mut first = {
                let repository = repository.clone();
                let scope = scope.clone();
                tokio::spawn(async move {
                    let ttl = Duration::from_millis(100);
                    match kind {
                        ClaimKind::State => repository
                            .claim_with_state(&scope, owner, ttl)
                            .await
                            .map(|claimed| claimed.token),
                        ClaimKind::Lease => repository.claim(&scope, owner, ttl).await,
                        ClaimKind::Render => repository
                            .claim_record_using::<StoreError>(
                                &scope,
                                owner,
                                crate::store::LeaseTiming {
                                    clock: &Clock::new(),
                                    ttl,
                                },
                                None,
                                None,
                                (
                                    StorageBudget::new(Duration::from_secs(1), "claim timed out")
                                        .unwrap(),
                                    (&CancellationToken::new(), || StoreError::Closed),
                                ),
                            )
                            .await
                            .map(|(lease, _)| lease.token),
                    }
                })
            };
            tokio::select! {
                _ = gate.sampled.notified() => {}
                result = &mut first => panic!("claim completed before its gate: {result:?}"),
            }
            let committed = store.load_control(&scope).await.unwrap().unwrap();
            let lease = committed.lease.unwrap();
            assert_eq!(lease.token.owner, owner);
            tokio::time::advance(Duration::from_millis(110)).await;
            gate.resume.notify_one();

            assert_eq!(first.await.unwrap(), Err(StoreError::LeaseLost));
            assert_eq!(store.load_control(&scope).await.unwrap(), Some(committed));
            let successor = repository
                .claim(&scope, Uuid::from_u128(2), Duration::from_secs(1))
                .await
                .unwrap();
            assert!(successor.fence > lease.token.fence);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn terminal_render_receipts_survive_expiry_but_not_takeover() {
        use crate::{
            engine::{Engine, EngineConfig, EngineError, Transition},
            model::{Message, Screen},
            simulation::SimulatedTransport,
            store::DeliveryState,
        };

        for (wave, park_write, successor) in [
            (false, false, false),
            (false, true, false),
            (false, true, true),
            (true, false, false),
        ] {
            let scope = Scope::private(BotId(1), UserId(1));
            let store = Arc::new(LimitedStore::default());
            let transport = Arc::new(SimulatedTransport::new(false));
            let engine = Engine::new(store.clone(), transport.clone())
                .configured(EngineConfig {
                    lease_duration: Duration::from_millis(100),
                    request_timeout: Duration::from_secs(2),
                    ..Default::default()
                })
                .unwrap();
            let screen = |text| {
                if wave {
                    Screen::new("render", ["a", "b"].map(|key| Message::text(key, text)))
                } else {
                    Screen::text("render", text)
                }
            };
            let initial = if wave {
                Transition::update_current(screen("old"))
            } else {
                Transition::default()
            };
            engine
                .transition(&scope, initial, None, &CancellationToken::new())
                .await
                .unwrap();
            let before = transport.call_count().unwrap();
            let desired = screen("new");
            let read = Arc::new(ScanGate::default());
            *store.state_read_gate.lock().unwrap() = Some((scope.clone(), read.clone()));
            let mut render = tokio::spawn({
                let engine = engine.clone();
                let scope = scope.clone();
                let desired = desired.clone();
                async move {
                    engine
                        .transition(
                            &scope,
                            Transition::update_current(desired),
                            None,
                            &CancellationToken::new(),
                        )
                        .await
                }
            });
            tokio::select! {
                _ = read.sampled.notified() => {},
                result = &mut render => panic!("render did not reach terminal settlement: {result:?}"),
            }
            let dispatched = before + desired.messages.len();
            assert_eq!(transport.call_count().unwrap(), dispatched);
            let mut row = store.inner.load_state(&scope).await.unwrap().unwrap();
            let expected = row.control;
            assert_eq!(row.state.pending.len(), desired.messages.len());
            assert!(
                row.state
                    .pending
                    .iter()
                    .all(|op| op.delivery == DeliveryState::InFlight)
            );
            row.state
                .data
                .insert("concurrent".into(), serde_json::Value::Bool(true));
            row.control.version += 1;
            assert!(
                store
                    .inner
                    .compare_exchange_state(&scope, expected, &row, None, None)
                    .await
                    .unwrap()
            );
            let gate = if park_write {
                let write = Arc::new(ScanGate::default());
                *store.fenced_write_gate.lock().unwrap() = Some(write.clone());
                read.resume.notify_one();
                tokio::select! {
                    _ = write.sampled.notified() => {},
                    result = &mut render => panic!("render did not reach live terminal write: {result:?}"),
                }
                write
            } else {
                read
            };
            tokio::time::advance(Duration::from_millis(110)).await;
            let successor = if successor {
                Some(
                    engine
                        .repository()
                        .claim(&scope, Uuid::new_v4(), Duration::from_secs(1))
                        .await
                        .unwrap(),
                )
            } else {
                None
            };
            gate.resume.notify_one();
            let result = render.await.unwrap();
            let saved = store.inner.load_state(&scope).await.unwrap().unwrap();
            assert_eq!(
                saved.state.data["concurrent"],
                serde_json::Value::Bool(true)
            );
            if let Some(token) = successor {
                assert!(matches!(
                    result,
                    Err(EngineError::Store(StoreError::LeaseLost))
                ));
                assert_eq!(saved.control.lease.unwrap().token, token);
                assert_eq!(saved.control.state_revision, expected.state_revision);
                assert_eq!(saved.state.pending, row.state.pending);
            } else {
                assert_eq!(result.unwrap(), saved.state);
                assert!(saved.control.lease.is_none());
                assert_eq!(saved.control.state_revision, expected.state_revision + 1);
                assert!(saved.state.pending.is_empty());
                assert!(
                    saved
                        .state
                        .observed
                        .iter()
                        .map(|item| &item.message)
                        .eq(desired.messages.iter())
                );
                engine
                    .recover(&scope, &CancellationToken::new())
                    .await
                    .unwrap();
            }
            assert_eq!(transport.call_count().unwrap(), dispatched);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn nonterminal_render_evidence_survives_render_lease_expiry() {
        use crate::{
            engine::{Engine, EngineConfig, EngineError, Transition},
            model::{Message, Screen},
            rate::{Deadline, RateController},
            simulation::{CallKind, Fault, SimulatedTransport},
            store::DeliveryState,
            transport::TransportError,
        };

        for (flooded, wave) in [(false, false), (true, false), (false, true), (true, true)] {
            let scope = Scope::private(BotId(1), UserId(1));
            let store = Arc::new(LimitedStore::default());
            let transport = Arc::new(SimulatedTransport::new(false));
            let engine = Engine::new(store.clone(), transport.clone())
                .with_rate_controller(Arc::new(RateController::persistent(store.clone())))
                .configured(EngineConfig {
                    lease_duration: Duration::from_millis(100),
                    request_timeout: Duration::from_secs(2),
                    ..Default::default()
                })
                .unwrap();
            let desired = if wave {
                let prior = Screen::new(
                    "render",
                    [Message::text("a", "old"), Message::text("b", "old")],
                );
                engine
                    .transition(
                        &scope,
                        Transition::update_current(prior),
                        None,
                        &CancellationToken::new(),
                    )
                    .await
                    .unwrap();
                Screen::new(
                    "render",
                    ["a", "b", "c"].map(|key| Message::text(key, "updated")),
                )
            } else {
                Screen::new(
                    "render",
                    [Message::text("a", "first"), Message::text("b", "second")],
                )
            };
            let before = transport.call_count().unwrap();
            let dispatched = before + if wave { 2 } else { 1 };
            if flooded {
                transport
                    .inject(Fault {
                        kind: if wave { CallKind::Edit } else { CallKind::Send },
                        after_apply: false,
                        error: TransportError::FloodWait(Deadline::after(Duration::from_secs(1))),
                    })
                    .unwrap();
            }
            let read = Arc::new(ScanGate::default());
            *store.state_read_gate.lock().unwrap() = Some((scope.clone(), read.clone()));
            let cancel = CancellationToken::new();
            let mut render = tokio::spawn({
                let engine = engine.clone();
                let scope = scope.clone();
                let desired = desired.clone();
                let cancel = cancel.clone();
                async move {
                    engine
                        .transition(&scope, Transition::update_current(desired), None, &cancel)
                        .await
                }
            });
            tokio::select! {
                _ = read.sampled.notified() => {},
                result = &mut render => panic!("render did not reach its first settlement: {result:?}"),
            }
            assert_eq!(transport.call_count().unwrap(), dispatched);
            let mut row = store.inner.load_state(&scope).await.unwrap().unwrap();
            let expected = row.control;
            let head = row.state.pending[0].id;
            let tail = row.state.pending.back().unwrap().id;
            assert_eq!(row.state.pending[0].delivery, DeliveryState::InFlight);
            row.control.version += 1;
            row.state
                .data
                .insert("concurrent".into(), serde_json::Value::Bool(true));
            assert!(
                store
                    .inner
                    .compare_exchange_state(&scope, expected, &row, None, None)
                    .await
                    .unwrap()
            );
            tokio::time::advance(Duration::from_millis(110)).await;
            cancel.cancel();
            // The journal read is still parked. A fresh controller must see
            // the bot-wide deadline without ever reading this render scope.
            let observer = RateController::persistent(store.clone());
            let shared = observer
                .admission_deadline(
                    scope.bot,
                    &CancellationToken::new(),
                    Some(Instant::now() + Duration::from_secs(2)),
                )
                .await
                .unwrap();
            assert_eq!(shared.is_some(), flooded);
            read.resume.notify_one();
            assert!(matches!(
                render.await.unwrap(),
                Err(EngineError::Store(StoreError::LeaseLost) | EngineError::Cancelled)
            ));
            assert_eq!(transport.call_count().unwrap(), dispatched);
            let saved = store.inner.load_state(&scope).await.unwrap().unwrap();
            assert_eq!(saved.control.state_revision, expected.state_revision + 1);
            assert_eq!(
                saved.state.data["concurrent"],
                serde_json::Value::Bool(true)
            );
            assert_eq!(saved.state.pending.back().unwrap().id, tail);
            assert_eq!(saved.state.pending.back().unwrap().attempts, 0);
            if flooded {
                if wave {
                    assert_eq!(
                        saved.state.observed[0].message.content,
                        Message::text("a", "old").content
                    );
                    assert_eq!(saved.state.observed[1].message, desired.messages[1]);
                } else {
                    assert!(saved.state.observed.is_empty());
                }
                assert_eq!(saved.state.pending[0].id, head);
                assert_eq!(saved.state.pending[0].delivery, DeliveryState::Ready);
                assert_eq!(saved.state.pending[0].attempts, 1);
                let earliest = expected.lease.unwrap().expires_at_ms;
                assert!(saved.state.pending[0].not_before_ms.as_millis() > u128::from(earliest));
                assert!(saved.state.cooldown_until.as_millis() > u128::from(earliest));
                assert_eq!(shared, Some(saved.state.cooldown_until));
            } else {
                assert_eq!(saved.state.pending.len(), 1);
                let prefix = &desired.messages[..desired.messages.len() - 1];
                assert!(
                    saved
                        .state
                        .observed
                        .iter()
                        .map(|item| &item.message)
                        .eq(prefix)
                );
            }
            let recovered = engine
                .recover(&scope, &CancellationToken::new())
                .await
                .unwrap();
            assert!(recovered.pending.is_empty());
            assert!(
                recovered
                    .observed
                    .iter()
                    .map(|item| &item.message)
                    .eq(desired.messages.iter())
            );
            assert_eq!(
                transport.call_count().unwrap(),
                before + desired.messages.len() + usize::from(flooded)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cooldown_publication_coalesces_extensions_during_reads_and_cas_retries() {
        use crate::rate::{RateController, coordination_scope};

        for cas_miss in [false, true] {
            let bot = BotId(1);
            let scope = coordination_scope(bot);
            let store = Arc::new(LimitedStore::default());
            let rate = RateController::persistent(store.clone());
            let cancel = CancellationToken::new();
            let original = rate.defer(bot, Duration::from_secs(1));
            let publication = rate.publish(bot, &cancel);
            tokio::pin!(publication);
            let latest;
            if cas_miss {
                let insert = Arc::new(DispatchedWriteGate::default());
                *store.admission_write_gate.lock().unwrap() = Some(insert.clone());
                tokio::select! {
                    _ = insert.dispatched.notified() => {},
                    result = &mut publication => panic!("publication did not reach its first CAS: {result:?}"),
                }
                latest = rate.defer(bot, Duration::from_secs(2));
                let competing = Record {
                    state: crate::store::State {
                        shared_cooldown: Some(original),
                        ..Default::default()
                    },
                    ..Default::default()
                };
                assert!(
                    store
                        .inner
                        .compare_exchange(&scope, None, &competing, None)
                        .await
                        .unwrap()
                );
                insert.resume.notify_one();
            } else {
                let read = Arc::new(ScanGate::default());
                *store.state_read_gate.lock().unwrap() = Some((scope.clone(), read.clone()));
                tokio::select! {
                    _ = read.sampled.notified() => {},
                    result = &mut publication => panic!("publication did not reach its state read: {result:?}"),
                }
                latest = rate.defer(bot, Duration::from_secs(2));
                read.resume.notify_one();
            }
            publication.await.unwrap();
            let saved = store.inner.load_state(&scope).await.unwrap().unwrap();
            assert_eq!(saved.state.shared_cooldown, Some(latest));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cooldown_admission_publishes_a_new_extension_from_its_in_progress_read() {
        use crate::rate::{RateController, coordination_scope};

        let bot = BotId(1);
        let scope = coordination_scope(bot);
        let store = Arc::new(LimitedStore::default());
        let rate = RateController::persistent(store.clone());
        let cancel = CancellationToken::new();
        let first = Arc::new(ScanGate::default());
        *store.state_read_gate.lock().unwrap() = Some((scope.clone(), first.clone()));
        let admission =
            rate.admission_deadline(bot, &cancel, Some(Instant::now() + Duration::from_secs(3)));
        tokio::pin!(admission);
        tokio::select! {
            _ = first.sampled.notified() => {},
            result = &mut admission => panic!("admission did not reach its first read: {result:?}"),
        }
        let latest = rate.defer(bot, Duration::from_secs(1));
        let second = Arc::new(ScanGate::default());
        *store.state_read_gate.lock().unwrap() = Some((scope.clone(), second.clone()));
        first.resume.notify_one();
        tokio::select! {
            _ = second.sampled.notified() => panic!("admission ignored an extension and had to read again"),
            result = &mut admission => assert_eq!(result.unwrap(), Some(latest)),
        }
        let saved = store.inner.load_state(&scope).await.unwrap().unwrap();
        assert_eq!(saved.state.shared_cooldown, Some(latest));
    }

    #[tokio::test(start_paused = true)]
    async fn acknowledged_unissued_send_is_recoverable_until_the_render_token_changes() {
        use crate::{
            engine::{Engine, EngineConfig, EngineError, Transition},
            model::Screen,
            simulation::SimulatedTransport,
            store::DeliveryState,
        };

        for (cancelled, successor, changed_mark) in [
            (true, false, false),
            (false, false, false),
            (false, true, false),
            (false, false, true),
        ] {
            let store = Arc::new(LimitedStore::default());
            let transport = Arc::new(SimulatedTransport::new(false));
            let engine = Engine::new(store.clone(), transport.clone())
                .configured(EngineConfig {
                    lease_duration: Duration::from_millis(100),
                    request_timeout: Duration::from_secs(2),
                    ..Default::default()
                })
                .unwrap();
            let scope = Scope::private(BotId(1), UserId(1));
            let cancel = CancellationToken::new();
            engine
                .transition(&scope, Transition::default(), None, &cancel)
                .await
                .unwrap();

            let intent = Arc::new(ScanGate::default());
            *store.write_ack_gate.lock().unwrap() = Some(intent.clone());
            let mut render = tokio::spawn({
                let engine = engine.clone();
                let scope = scope.clone();
                let cancel = cancel.clone();
                async move {
                    engine
                        .transition(
                            &scope,
                            Transition::update_current(Screen::text("send", "content")),
                            None,
                            &cancel,
                        )
                        .await
                }
            });
            tokio::select! {
                _ = intent.sampled.notified() => {},
                result = &mut render => panic!("did not persist intent: {result:?}"),
            }
            let mark = Arc::new(ScanGate::default());
            *store.write_ack_gate.lock().unwrap() = Some(mark.clone());
            intent.resume.notify_one();
            tokio::select! {
                _ = mark.sampled.notified() => {},
                result = &mut render => panic!("did not mark dispatch: {result:?}"),
            }
            let mut current = store.inner.load_state(&scope).await.unwrap().unwrap();
            let operation = current.state.pending[0].id;
            assert_eq!(current.state.pending[0].delivery, DeliveryState::InFlight);
            assert_eq!(current.state.pending[0].attempts, 1);
            if cancelled {
                cancel.cancel();
            } else {
                tokio::time::advance(Duration::from_millis(110)).await;
            }
            // A concurrent state-only update may keep the logical render
            // revision. Cleanup must not replace that newer state body.
            let expected = current.control;
            current.control.version += 1;
            current
                .state
                .data
                .insert("concurrent".into(), serde_json::Value::Bool(true));
            if changed_mark {
                current.state.pending[0].last_error = Some("updated journal evidence".into());
            }
            assert!(
                store
                    .inner
                    .compare_exchange_state(&scope, expected, &current, None, None)
                    .await
                    .unwrap()
            );
            let new_owner = if successor {
                Some(
                    engine
                        .repository()
                        .claim(&scope, Uuid::new_v4(), Duration::from_secs(1))
                        .await
                        .unwrap(),
                )
            } else {
                None
            };
            mark.resume.notify_one();
            let error = render.await.unwrap().unwrap_err();
            if cancelled {
                assert!(matches!(error, EngineError::Cancelled));
            } else if changed_mark {
                assert!(matches!(
                    error,
                    EngineError::Store(StoreError::LeaseLost | StoreError::Conflict)
                ));
            } else {
                assert!(matches!(error, EngineError::Store(StoreError::LeaseLost)));
            }
            assert_eq!(transport.call_count().unwrap(), 0);
            let end = store.inner.load_state(&scope).await.unwrap().unwrap();
            assert_eq!(end.state.data["concurrent"], serde_json::Value::Bool(true));
            assert_eq!(end.state.pending[0].id, operation);
            if successor || changed_mark {
                if let Some(token) = new_owner {
                    assert_eq!(end.control.lease.unwrap().token, token);
                }
                if changed_mark {
                    assert_eq!(
                        end.state.pending[0].last_error.as_deref(),
                        Some("updated journal evidence")
                    );
                }
                assert_eq!(end.control.state_revision, expected.state_revision);
                assert_eq!(end.state.pending[0].delivery, DeliveryState::InFlight);
                assert_eq!(end.state.pending[0].attempts, 1);
            } else {
                assert_eq!(end.control.state_revision, expected.state_revision + 1);
                assert_eq!(end.state.pending[0].delivery, DeliveryState::Ready);
                assert_eq!(end.state.pending[0].attempts, 0);
                let recovered = engine
                    .recover(&scope, &CancellationToken::new())
                    .await
                    .unwrap();
                assert!(recovered.pending.is_empty());
                assert_eq!(transport.call_count().unwrap(), 1);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn render_claim_reloads_inbox_changed_without_a_state_revision() {
        use crate::{
            engine::{Engine, Transition},
            model::Screen,
            simulation::SimulatedTransport,
        };

        let store = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let transport = Arc::new(SimulatedTransport::default());
        let engine = Engine::new(store.clone(), transport.clone());
        let envelope = event(1);
        let scope = envelope.scope.clone();
        let cancel = CancellationToken::new();
        engine
            .transition(&scope, Transition::default(), None, &cancel)
            .await
            .unwrap();
        let snapshot = engine.repository().load_snapshot(&scope).await.unwrap();
        let version = snapshot.view().version;
        assert!(snapshot.view().inbox.queue.is_empty());

        inbox.ingest(envelope).await.unwrap();
        let claim = inbox
            .claim(&scope, Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        let latest = store.load_control(&scope).await.unwrap().unwrap();
        assert!(latest.version > version);
        assert_eq!(latest.state_revision, snapshot.revision());
        assert!(snapshot.view().inbox.queue.is_empty());

        let context = Context::from_claim(claim.clone(), cancel);
        let transition = context.bind(Transition::update_current(Screen::text("new", "content")));
        let state = engine
            .transition_from(snapshot, transition, Some(0), &context.cancel)
            .await
            .unwrap();
        assert!(state.applied_events.contains(&context.envelope.id));
        assert_eq!(state.generation, 1);
        assert_eq!(transport.call_count().unwrap(), 1);
        inbox.complete(&claim).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn expired_render_or_event_authority_cannot_change_a_durable_revision() {
        for (with_event, changes_inbox) in [(false, false), (true, false), (true, true)] {
            let store = Arc::new(LimitedStore::default());
            let repository = Repository::new(store.clone());
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let envelope = event(1);
            let scope = envelope.scope.clone();
            inbox.ingest(envelope).await.unwrap();
            let render_ttl = if with_event { 1000 } else { 100 };
            let token = repository
                .claim(&scope, Uuid::new_v4(), Duration::from_millis(render_ttl))
                .await
                .unwrap();
            let event = if with_event {
                Some(
                    inbox
                        .claim(&scope, Duration::from_millis(100))
                        .await
                        .unwrap()
                        .unwrap(),
                )
            } else {
                None
            };
            let expected = store.load_control(&scope).await.unwrap().unwrap();
            let clock = inbox.clock.clone();
            let gate = Arc::new(ScanGate::default());
            *store.fenced_write_gate.lock().unwrap() = Some(gate.clone());
            let mut pending = {
                let scope = scope.clone();
                tokio::spawn(async move {
                    let mut state = crate::store::State::default();
                    state
                        .data
                        .insert("late".into(), serde_json::Value::Bool(true));
                    if changes_inbox {
                        let event = event.unwrap();
                        repository
                            .save_render_inbox::<StoreError>(
                                &scope,
                                (token, 0),
                                state,
                                &clock,
                                crate::store::RenderInboxEffects {
                                    fence: Some(event.fence()),
                                    release: false,
                                    inspect: None::<fn(InboxView<'_>, u64) -> Result<(), StoreError>>,
                                    update: Some(|partition: &mut Partition| {
                                        partition.queue[0].last_error = Some("late effect".into());
                                        Ok(())
                                    }),
                                },
                                (None, None, None),
                            )
                            .await
                    } else if let Some(event) = event {
                        repository
                            .save_render_state::<StoreError>(
                                &scope,
                                (token, 0),
                                state,
                                &clock,
                                (Some(event.fence()), false),
                                (None, None, None),
                            )
                            .await
                    } else {
                        repository.save(&scope, token, 0, state).await
                    }
                })
            };
            tokio::select! {
                _ = gate.sampled.notified() => {}
                result = &mut pending => panic!("write did not reach the gate: {result:?}"),
            }
            // The render lease remains live in the two-lease case.
            tokio::time::advance(Duration::from_millis(110)).await;
            gate.resume.notify_one();

            assert!(matches!(pending.await.unwrap(), Err(StoreError::LeaseLost)));
            let current = store.load(&scope).await.unwrap().unwrap();
            assert_eq!(current.control(), expected);
            assert!(current.state.data.is_empty());
            assert!(current.inbox.queue[0].last_error.is_none());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn proposal_deadline_fences_queued_reads_and_writes_but_not_acknowledgements() {
        use crate::{
            engine::{Engine, EngineError, Transition},
            model::Screen,
            scheduler::Mutation,
            simulation::SimulatedTransport,
        };

        #[derive(Clone, Copy)]
        enum Park {
            Read,
            Write,
            Acknowledgement,
        }

        for network in [false, true] {
            for jobs in [false, true] {
                for parked_at in [Park::Read, Park::Write, Park::Acknowledgement] {
                    let store = Arc::new(LimitedStore::default());
                    let transport = Arc::new(SimulatedTransport::default());
                    let engine = Engine::new(store.clone(), transport.clone());
                    let scope = Scope::private(BotId(1), UserId(1));
                    // Ensure the claim uses the snapshot's lease-only CAS, so
                    // the gates below affect only the fresh proposal.
                    engine
                        .transition(
                            &scope,
                            Transition::default(),
                            None,
                            &CancellationToken::new(),
                        )
                        .await
                        .unwrap();
                    let initial = engine.repository().load_snapshot(&scope).await.unwrap();
                    let revision = initial.revision();
                    // Neither commit should reload the full render state.
                    store.reject_record_reads.store(true, Ordering::Relaxed);
                    let mut transition = Transition::default().with_data("new", true).unwrap();
                    if network {
                        transition.screen = Some(Screen::text("new", "content"));
                    }
                    if jobs {
                        transition.jobs.push(Mutation::Schedule(Schedule::once(
                            JobId("next".into()),
                            "next".into(),
                            serde_json::Value::Null,
                            0,
                        )));
                    }

                    let gate = Arc::new(ScanGate::default());
                    let slot = match parked_at {
                        Park::Read if jobs => &store.inbox_read_gate,
                        Park::Read => &store.control_read_gate,
                        Park::Write => &store.fenced_write_gate,
                        Park::Acknowledgement => &store.write_ack_gate,
                    };
                    *slot.lock().unwrap() = Some(gate.clone());
                    let cutoff = Instant::now() + Duration::from_secs(1);
                    let mut rendered = tokio::spawn(async move {
                        engine
                            .transition_from_before(
                                initial,
                                transition,
                                None,
                                Some(cutoff),
                                &CancellationToken::new(),
                            )
                            .await
                    });
                    tokio::select! {
                        _ = gate.sampled.notified() => {}
                        result = &mut rendered => panic!("proposal did not reach the gate: {result:?}"),
                    }
                    let committed = matches!(parked_at, Park::Acknowledgement);
                    let record = store.inner.load(&scope).await.unwrap().unwrap();
                    assert_eq!(record.state_revision, revision + u64::from(committed));
                    assert_eq!(transport.call_count().unwrap(), 0);
                    tokio::time::advance(Duration::from_millis(1001)).await;
                    let result = if matches!(parked_at, Park::Read) {
                        // A parked read must return at the proposal cutoff
                        // without the backend ever unblocking it.
                        tokio::time::timeout(Duration::from_millis(5), rendered)
                            .await
                            .unwrap()
                    } else {
                        gate.resume.notify_one();
                        rendered.await
                    }
                    .unwrap();

                    let record = store.inner.load(&scope).await.unwrap().unwrap();
                    if committed {
                        result.unwrap();
                        assert!(record.state.data.contains_key("new"));
                    } else {
                        assert!(matches!(result, Err(EngineError::ProposalExpired)));
                        assert_eq!(record.state_revision, revision);
                        assert!(record.state.data.is_empty());
                    }
                    assert_eq!(record.state.desired.is_some(), committed && network);
                    assert_eq!(!record.inbox.jobs.is_empty(), committed && jobs);
                    assert_eq!(
                        transport.call_count().unwrap(),
                        usize::from(committed && network)
                    );
                    assert!(record.lease.is_none() && record.state.pending.is_empty());
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn projected_render_rechecks_cancelled_job_after_cas_miss() {
        use crate::{
            engine::{Engine, EngineError, Transition},
            model::Screen,
            simulation::SimulatedTransport,
        };

        for network in [false, true] {
            let store = Arc::new(LimitedStore::default());
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
            let transport = Arc::new(SimulatedTransport::default());
            let engine = Engine::new(store.clone(), transport.clone());
            let scope = event(1).scope;
            let job = JobId("cancelled".into());
            scheduler
                .schedule(
                    &scope,
                    Schedule::once(job.clone(), "job".into(), serde_json::Value::Null, 0),
                )
                .await
                .unwrap();
            inbox.discover(None, 1).await.unwrap();
            let claim = inbox
                .claim(&scope, Duration::from_secs(5))
                .await
                .unwrap()
                .unwrap();
            let context = Context::from_claim(claim.clone(), CancellationToken::new());
            let initial = engine.repository().load_snapshot(&scope).await.unwrap();
            let revision = initial.revision();
            let mut transition = Transition::default().with_data("new", true).unwrap();
            if network {
                transition.screen = Some(Screen::text("new", "must not send"));
            }
            let transition = context.bind(transition);
            let gate = Arc::new(ScanGate::default());
            *store.fenced_write_gate.lock().unwrap() = Some(gate.clone());
            let mut render = tokio::spawn(async move {
                engine
                    .transition_from(initial, transition, None, &context.cancel)
                    .await
            });
            tokio::select! {
                _ = gate.sampled.notified() => {}
                result = &mut render => panic!("proposal did not reach the state CAS: {result:?}"),
            }
            scheduler.cancel(&scope, job).await.unwrap();
            gate.resume.notify_one();

            assert!(matches!(
                render.await.unwrap(),
                Err(EngineError::Store(StoreError::JobCancelled))
            ));
            let record = store.load(&scope).await.unwrap().unwrap();
            assert_eq!(record.state_revision, revision);
            assert!(record.state.data.is_empty() && record.state.pending.is_empty());
            assert!(record.state.desired.is_none() && record.state.applied_events.is_empty());
            assert_eq!(record.inbox.lease.unwrap().token, claim.token);
            assert_eq!(transport.call_count().unwrap(), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn draft_allocation_rechecks_lease_and_receipts_without_a_whole_record_write() {
        use crate::{
            draft,
            engine::{Engine, Transition},
            simulation::SimulatedTransport,
        };

        #[derive(Clone, Copy)]
        enum Race {
            CompetingAllocation,
            RenderReceipt,
            LeaseExpiry,
            CancelAfterCommit,
        }

        for race in [
            Race::CompetingAllocation,
            Race::RenderReceipt,
            Race::LeaseExpiry,
            Race::CancelAfterCommit,
        ] {
            let store = Arc::new(LimitedStore::default());
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let engine = Engine::new(store.clone(), Arc::new(SimulatedTransport::default()));
            let input = event(1);
            let scope = input.scope.clone();
            let cancel = CancellationToken::new();
            let state = engine
                .transition(
                    &scope,
                    Transition::default().with_data("kept", true).unwrap(),
                    None,
                    &cancel,
                )
                .await
                .unwrap();
            inbox.ingest(input).await.unwrap();
            let claim = inbox
                .claim(&scope, Duration::from_secs(5))
                .await
                .unwrap()
                .unwrap();
            let before = store.load_control(&scope).await.unwrap().unwrap();
            store.reject_record_writes.store(true, Ordering::Relaxed);

            let gate = Arc::new(ScanGate::default());
            let slot = if matches!(race, Race::CancelAfterCommit) {
                &store.write_ack_gate
            } else {
                &store.fenced_write_gate
            };
            *slot.lock().unwrap() = Some(gate.clone());
            let context = Context::from_claim(claim.clone(), cancel.clone());
            let mut allocate = tokio::spawn({
                let engine = engine.clone();
                async move { draft::Session::for_event(&engine, &context).await }
            });
            tokio::select! {
                _ = gate.sampled.notified() => {}
                result = &mut allocate => panic!("allocation did not reach its inbox write: {result:?}"),
            }
            let retry = Context::from_claim(claim, CancellationToken::new());
            let winner = match race {
                Race::CompetingAllocation => {
                    Some(draft::Session::for_event(&engine, &retry).await.unwrap().id)
                }
                Race::RenderReceipt => {
                    engine
                        .transition(
                            &scope,
                            retry.bind(Transition::default().with_data("receipt", true).unwrap()),
                            Some(state.generation),
                            &retry.cancel,
                        )
                        .await
                        .unwrap();
                    None
                }
                Race::LeaseExpiry => {
                    tokio::time::advance(Duration::from_secs(6)).await;
                    None
                }
                Race::CancelAfterCommit => {
                    let row = store.inner.load(&scope).await.unwrap().unwrap();
                    cancel.cancel();
                    Some(row.inbox.queue[0].draft.unwrap().id)
                }
            };
            gate.resume.notify_one();
            let result = allocate.await.unwrap();
            match race {
                Race::CompetingAllocation => assert_eq!(result.unwrap().id, winner.unwrap()),
                Race::RenderReceipt => {
                    assert!(matches!(result, Err(draft::Error::IntentCommitted)))
                }
                Race::LeaseExpiry => assert!(matches!(
                    result,
                    Err(draft::Error::Store(StoreError::LeaseLost))
                )),
                Race::CancelAfterCommit => {
                    assert!(matches!(result, Err(draft::Error::Cancelled)));
                    assert_eq!(
                        draft::Session::for_event(&engine, &retry).await.unwrap().id,
                        winner.unwrap()
                    );
                }
            }
            let stored = store.inner.load(&scope).await.unwrap().unwrap();
            assert_eq!(
                stored.inbox.queue[0].draft.map(|attempt| attempt.id),
                winner
            );
            if matches!(race, Race::RenderReceipt) {
                assert!(stored.state.applied_events.contains(&retry.envelope.id));
            } else {
                assert_eq!(stored.state, state);
                assert_eq!(stored.state_revision, before.state_revision);
                assert_eq!(stored.version, before.version + u64::from(winner.is_some()));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn final_draft_rechecks_stop_and_generation_without_reloading_state() {
        use crate::{
            draft,
            engine::{Engine, EngineError, Transition},
            model::Screen,
            scheduler::Mutation,
            simulation::SimulatedTransport,
        };

        #[derive(Clone, Copy)]
        enum Interference {
            None,
            Stop,
            Generation,
        }

        for (bound, jobs, interference) in [false, true].into_iter().flat_map(|bound| {
            [false, true].into_iter().flat_map(move |jobs| {
                [
                    Interference::None,
                    Interference::Stop,
                    Interference::Generation,
                ]
                .into_iter()
                .map(move |interference| (bound, jobs, interference))
            })
        }) {
            let store = Arc::new(LimitedStore::default());
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let transport = Arc::new(SimulatedTransport::default());
            let engine = Engine::new(store.clone(), transport.clone());
            let first = event(1);
            let scope = first.scope.clone();
            inbox.ingest(first.clone()).await.unwrap();
            let cancel = CancellationToken::new();
            let context = if bound {
                let claim = inbox
                    .claim(&scope, Duration::from_secs(5))
                    .await
                    .unwrap()
                    .unwrap();
                Some(Context::from_claim(claim, cancel.clone()))
            } else {
                None
            };
            let draft = if let Some(context) = &context {
                draft::Session::for_event(&engine, context).await.unwrap()
            } else {
                draft::Session::new(scope.clone(), 0)
            };
            let snapshot = engine.repository().load_snapshot(&scope).await.unwrap();
            let revision = snapshot.revision();
            store.reject_record_reads.store(true, Ordering::Relaxed);
            let mut transition = Transition::update_current(Screen::text("final", "content"));
            if let Some(context) = context {
                transition = context.bind(transition);
            }
            transition.draft_id = Some(draft.id);
            if jobs {
                transition.jobs.push(Mutation::Schedule(Schedule::once(
                    JobId("after-draft".into()),
                    "next".into(),
                    serde_json::Value::Null,
                    0,
                )));
            }
            let gate = Arc::new(ScanGate::default());
            *store.fenced_write_gate.lock().unwrap() = Some(gate.clone());
            let draft_id = draft.id.get();
            let mut render = tokio::spawn(async move {
                engine
                    .transition_from(snapshot, transition, Some(draft.generation), &cancel)
                    .await
            });
            tokio::select! {
                _ = gate.sampled.notified() => {}
                result = &mut render => panic!("draft did not reach its journal write: {result:?}"),
            }
            match interference {
                Interference::None => {}
                Interference::Stop => {
                    assert_eq!(
                        inbox
                            .ingest(Envelope {
                                id: EventId("stop-during-draft-commit".into()),
                                actor: scope.owner,
                                event: Event::GenerationStopped { draft_id },
                                ..first
                            })
                            .await
                            .unwrap(),
                        Admission::Accepted
                    );
                }
                Interference::Generation => {
                    let mut replacement = store.inner.load_state(&scope).await.unwrap().unwrap();
                    let expected = replacement.control;
                    assert_eq!(expected.state_revision, revision);
                    replacement.control.version += 1;
                    replacement.state.generation = 2;
                    assert!(
                        store
                            .inner
                            .compare_exchange_state(&scope, expected, &replacement, None, None)
                            .await
                            .unwrap()
                    );
                }
            }
            gate.resume.notify_one();
            let result = render.await.unwrap();
            let record = store.inner.load(&scope).await.unwrap().unwrap();
            let committed = matches!(interference, Interference::None);
            match interference {
                Interference::None => {
                    assert_eq!(result.unwrap().generation, 1);
                    assert_eq!(
                        record
                            .state
                            .applied_events
                            .contains(&EventId("indexed-event".into())),
                        bound
                    );
                }
                Interference::Stop => {
                    assert!(matches!(
                        result,
                        Err(EngineError::Store(StoreError::GenerationStopped))
                    ));
                    assert_eq!(record.state.generation, 0);
                }
                Interference::Generation => {
                    assert!(matches!(
                        result,
                        Err(EngineError::Store(StoreError::Conflict))
                    ));
                    assert_eq!(record.state.generation, 2);
                }
            }
            if !committed {
                assert_eq!(record.state_revision, revision);
                assert!(record.state.applied_events.is_empty());
            }
            assert_eq!(record.state.desired.is_some(), committed);
            assert_eq!(!record.inbox.jobs.is_empty(), jobs && committed);
            assert_eq!(transport.call_count().unwrap(), usize::from(committed));
            assert!(record.lease.is_none() && record.state.pending.is_empty());
        }
    }

    #[tokio::test]
    async fn discovery_reads_only_maintenance_and_preserves_index_order() {
        let store = Arc::new(LimitedStore {
            max_inboxes: Some(1),
            ..Default::default()
        });
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let mut events = [event(1), event(2), event(3)];
        events.sort_by_cached_key(|event| event.scope.storage_key());
        let [mut first, middle, last] = events;
        first.event = Event::InlineQuery {
            query_id: 42i64.into(),
            query: "query".into(),
            offset: String::new(),
            chat_type: None,
            location: None,
        };
        let expected = [
            (first.scope.clone(), Priority::Query),
            (middle.scope.clone(), Priority::Normal),
            (last.scope.clone(), Priority::Normal),
        ];
        inbox.ingest(first).await.unwrap();
        inbox.ingest(last).await.unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        schedule_due(&scheduler, &middle.scope).await;

        let blocked = StoreError::Unavailable("maintenance payload read unavailable".into());
        *store.inbox_batch_error.lock().unwrap() = Some(blocked.clone());
        let partial = inbox.discover_page(None, 4, true).await.unwrap();
        assert_eq!(partial.record_error, Some(blocked));
        assert_eq!(
            partial
                .candidates
                .into_iter()
                .map(|candidate| (candidate.scope, candidate.priority))
                .collect::<Vec<_>>(),
            [expected[0].clone(), expected[2].clone()]
        );

        store.inbox_batch_sizes.lock().unwrap().clear();
        let (ready, tail) = inbox.discover(None, 4).await.unwrap();
        assert!(tail.is_none());
        assert_eq!(
            ready
                .into_iter()
                .map(|candidate| (candidate.scope, candidate.priority))
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(*store.inbox_batch_sizes.lock().unwrap(), [1]);
    }

    #[tokio::test]
    async fn discovery_keeps_every_scope_when_large_reads_are_rejected() {
        let store = Arc::new(LimitedStore {
            max_inboxes: Some(2),
            ..Default::default()
        });
        let inbox = Inbox::new(store, Default::default()).unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        let mut expected = Vec::new();
        for user in 1..=7 {
            let event = event(user);
            expected.push(event.scope.clone());
            schedule_due(&scheduler, &event.scope).await;
        }
        expected.sort_by_key(Scope::storage_key);
        let (candidates, next) = inbox.discover(None, 10).await.unwrap();
        assert!(next.is_none());
        assert_eq!(
            candidates
                .into_iter()
                .map(|candidate| candidate.scope)
                .collect::<Vec<_>>(),
            expected
        );
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_carries_learned_capacity_across_pages_and_retries_failed_probes() {
        let store = Arc::new(LimitedStore {
            max_inboxes: Some(3),
            ..Default::default()
        });
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        let mut expected = Vec::new();
        for user in 1..=48 {
            let envelope = event(user);
            expected.push(envelope.scope.clone());
            schedule_due(&scheduler, &envelope.scope).await;
        }
        expected.sort_by_cached_key(Scope::storage_key);
        store.inbox_batch_sizes.lock().unwrap().clear();

        let mut cursor = None;
        let mut actual = Vec::new();
        let mut warmed = Vec::new();
        for page in 0..6 {
            let (candidates, next) = inbox.discover(cursor.as_ref(), 8).await.unwrap();
            actual.extend(candidates.into_iter().map(|candidate| candidate.scope));
            cursor = next;
            let requests = std::mem::take(&mut *store.inbox_batch_sizes.lock().unwrap());
            if page == 0 {
                assert_eq!(requests.first(), Some(&8));
            } else {
                warmed.extend(requests);
            }
        }
        let (tail, next) = inbox.discover(cursor.as_ref(), 8).await.unwrap();
        assert!(tail.is_empty() && next.is_none());
        assert_eq!(actual, expected);
        assert_eq!(warmed.first(), Some(&3));
        let failed_probe = warmed.iter().position(|&size| size > 3).unwrap();
        assert_eq!(warmed.get(failed_probe + 1), Some(&3));

        // A fresh traversal should forget the learned batch cap. Re-arm
        // maintenance in its first page; the first pass already promoted it.
        for scope in &expected[..8] {
            schedule_due(&scheduler, scope).await;
        }

        store.inbox_batch_sizes.lock().unwrap().clear();
        inbox.discover(None, 8).await.unwrap();
        assert_eq!(store.inbox_batch_sizes.lock().unwrap().first(), Some(&8));
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_batch_capacity_retries_share_one_io_deadline() {
        let store = Arc::new(LimitedStore {
            max_inboxes: Some(1),
            inbox_batch_delay: Duration::from_millis(6),
            ..Default::default()
        });
        let inbox = Inbox::new(
            store.clone(),
            InboxConfig {
                io_timeout: Duration::from_millis(10),
                ..Default::default()
            },
        )
        .unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        for user in 1..=2 {
            schedule_due(&scheduler, &event(user).scope).await;
        }
        store.inbox_batch_sizes.lock().unwrap().clear();
        assert!(matches!(
            inbox.discover(None, 2).await,
            Err(StoreError::Unavailable(reason)) if reason == "inbox storage operation timed out"
        ));
        assert_eq!(*store.inbox_batch_sizes.lock().unwrap(), [2, 1]);
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_resumes_large_batches_after_probing_a_large_record() {
        use crate::store::MAX_LOAD_BATCH;

        // Leave room for successful prefixes at each size and a full batch
        // after recovery. The outlier must be first in storage-key order.
        let count = 5 * MAX_LOAD_BATCH;
        let large_scope = (1..=count as i64)
            .map(|user| event(user).scope)
            .min_by_key(Scope::storage_key)
            .unwrap();
        let store = Arc::new(LimitedStore {
            large_scope: Some(large_scope),
            ..LimitedStore::default()
        });
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        for user in 1..=count as i64 {
            schedule_due(&scheduler, &event(user).scope).await;
        }
        store.inbox_batch_sizes.lock().unwrap().clear();

        let (candidates, next) = inbox.discover(None, count + 1).await.unwrap();
        assert!(next.is_none());
        let mut actual: Vec<_> = candidates
            .into_iter()
            .map(|candidate| candidate.scope)
            .collect();
        actual.sort_unstable();
        assert_eq!(
            actual,
            (1..=count as i64)
                .map(|user| event(user).scope)
                .collect::<Vec<_>>()
        );
        let reads = store.inbox_batch_sizes.lock().unwrap();
        assert_eq!(reads.first(), Some(&MAX_LOAD_BATCH));
        let singleton = reads.iter().position(|&count| count == 1).unwrap();
        assert!(reads[singleton + 1..].contains(&MAX_LOAD_BATCH));
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_promotes_ordered_prefixes_under_a_record_size_limit() {
        use crate::scheduler::Status;

        const PAYLOAD_BYTES: usize = 4096;
        let store = Arc::new(LimitedStore {
            // Space for four retained schedules and two queue payloads, plus
            // their metadata, but not space for a third queued payload.
            max_inbox_bytes: Some(6 * PAYLOAD_BYTES + 2048),
            ..Default::default()
        });
        let inbox = Inbox::new(store, Default::default()).unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        let scope = event(1).scope;
        let jobs = [("z", 0), ("b", 1), ("c", 1), ("a", 2)];
        for (id, due) in jobs.into_iter().rev() {
            scheduler
                .schedule(
                    &scope,
                    Schedule::once(
                        JobId(id.into()),
                        "job".into(),
                        serde_json::Value::String("a".repeat(PAYLOAD_BYTES)),
                        due,
                    ),
                )
                .await
                .unwrap();
        }

        let (candidates, _) = inbox.discover(None, 1).await.unwrap();
        assert_eq!(candidates[0].scope, scope);
        let partition = inbox.inspect(&scope).await.unwrap();
        assert!(
            partition
                .queue
                .iter()
                .map(|entry| entry.job.as_ref().unwrap().id.0.as_str())
                .eq(["z", "b"])
        );

        // Even one new occurrence cannot fit now. Discovery reports the
        // rejection without abandoning the jobs or hiding the existing head.
        let page = inbox.discover_page(None, 1, true).await.unwrap();
        assert_eq!(page.record_error, Some(StoreError::RecordCapacity));
        assert_eq!(page.candidates[0].scope, scope);
        for (id, due_at_ms) in jobs.into_iter().skip(2) {
            assert_eq!(
                scheduler.status(&scope, &JobId(id.into())).await.unwrap(),
                Some(Status::Scheduled { due_at_ms })
            );
        }

        for (index, (id, _)) in jobs.into_iter().enumerate() {
            if index > 0 {
                let (candidates, _) = inbox.discover(None, 1).await.unwrap();
                assert_eq!(candidates[0].scope, scope);
            }
            let claim = inbox
                .claim(&scope, Duration::from_secs(5))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(claim.entry.job.as_ref().unwrap().id.0, id);
            assert_eq!(claim.entry.sequence, index as u64);
            inbox.complete(&claim).await.unwrap();
            assert_eq!(
                scheduler.status(&scope, &JobId(id.into())).await.unwrap(),
                Some(Status::Complete { completed: 1 })
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_does_not_retry_ambiguous_promotion_acknowledgements() {
        use crate::scheduler::Status;

        for error in [
            StoreError::Capacity,
            StoreError::Unavailable("lost test acknowledgement".into()),
        ] {
            let store = Arc::new(LimitedStore::default());
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
            let scope = event(1).scope;
            for id in ["first", "second"] {
                scheduler
                    .schedule(
                        &scope,
                        Schedule::once(JobId(id.into()), "job".into(), serde_json::Value::Null, 0),
                    )
                    .await
                    .unwrap();
            }
            *store.inbox_ack_error.lock().unwrap() = Some(error.clone());
            assert_eq!(inbox.discover(None, 1).await.unwrap_err(), error);
            assert_eq!(
                scheduler
                    .status(&scope, &JobId("second".into()))
                    .await
                    .unwrap(),
                Some(Status::Queued)
            );
        }
    }

    struct Complete;

    #[async_trait]
    impl Handler for Complete {
        async fn handle(&self, _: &Context) -> Result<(), HandlerError> {
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn losing_first_insert_retries_with_the_same_event_or_reports_duplicate() {
        for duplicate in [false, true] {
            let gate = Arc::new(DispatchedWriteGate::default());
            let store = Arc::new(LimitedStore {
                admission_write_gate: Mutex::new(Some(gate.clone())),
                ..LimitedStore::default()
            });
            let inbox = Inbox::new(store, Default::default()).unwrap();
            let winner = event(7);
            let scope = winner.scope.clone();
            let mut contender = winner.clone();
            if !duplicate {
                contender.id = EventId("contender".into());
            }
            let submitting = {
                let inbox = inbox.clone();
                tokio::spawn(async move { inbox.admit(contender, None).await })
            };
            gate.dispatched.notified().await;
            assert_eq!(
                inbox.admit(winner, None).await,
                Ok((Admission::Accepted, 0))
            );
            gate.resume.notify_one();
            let expected = if duplicate {
                (Admission::Duplicate, 0)
            } else {
                (Admission::Accepted, 1)
            };
            assert_eq!(submitting.await.unwrap(), Ok(expected));
            let partition = inbox.inspect(&scope).await.unwrap();
            let queued = partition
                .queue
                .iter()
                .map(|entry| entry.envelope.id.0.as_str());
            if duplicate {
                assert!(queued.eq(["indexed-event"]));
            } else {
                assert!(queued.eq(["indexed-event", "contender"]));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_cannot_prove_drain_after_a_dropped_admission_acknowledgement() {
        for timeout in [false, true] {
            let gate = Arc::new(DispatchedWriteGate::default());
            let store = Arc::new(LimitedStore {
                admission_write_gate: Mutex::new(Some(gate.clone())),
                ..LimitedStore::default()
            });
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let runtime = Runtime::new(
                inbox.clone(),
                Pipeline::new(Arc::new(Complete)),
                RuntimeConfig {
                    workers: 1,
                    ..RuntimeConfig::default()
                },
            )
            .unwrap();
            let ingress = runtime.ingress();
            let envelope = event(7);
            let scope = envelope.scope.clone();
            let submitter = tokio::spawn(async move {
                let budget = timeout.then(|| {
                    StorageBudget::new(Duration::from_millis(100), "test admission timeout")
                        .unwrap()
                });
                ingress.submit_before(envelope, budget, |_| {}).await
            });
            gate.dispatched.notified().await;
            if timeout {
                tokio::time::advance(Duration::from_millis(100)).await;
                assert!(matches!(
                    submitter.await.unwrap(),
                    Err(StoreError::Unavailable(_))
                ));
            } else {
                submitter.abort();
                assert!(submitter.await.unwrap_err().is_cancelled());
            }
            let stop = CancellationToken::new();
            stop.cancel();
            let report = runtime.run(stop).await.unwrap();
            assert_eq!(report.interrupted, 0);
            assert!(!report.ready_work_drained);
            assert!(store.load(&scope).await.unwrap().is_none());

            gate.resume.notify_one();
            gate.committed.notified().await;
            assert!(
                inbox
                    .claim(&scope, Duration::from_secs(1))
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_cannot_prove_drain_after_an_unacknowledged_worker_settlement() {
        let gate = Arc::new(DispatchedWriteGate::default());
        let store = Arc::new(LimitedStore {
            settlement_write_gate: Mutex::new(Some(gate.clone())),
            ..Default::default()
        });
        let io_timeout = Duration::from_millis(100);
        let inbox = Inbox::new(
            store.clone(),
            InboxConfig {
                io_timeout,
                ..Default::default()
            },
        )
        .unwrap();
        let first = event(7);
        let scope = first.scope.clone();
        inbox.ingest(first).await.unwrap();
        let mut follower = event(7);
        follower.id = EventId("follower".into());
        inbox.ingest(follower).await.unwrap();
        let grace = Duration::from_secs(1);
        let runtime = Runtime::new(
            inbox.clone(),
            Pipeline::new(Arc::new(Complete)),
            RuntimeConfig {
                workers: 1,
                poll_interval: Duration::from_millis(50),
                shutdown_grace: grace,
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        let started = Instant::now();
        let running = tokio::spawn(runtime.run(stop));
        gate.dispatched.notified().await;
        tokio::time::advance(io_timeout).await;
        let report = running.await.unwrap().unwrap();
        assert!(
            Instant::now() < started + grace,
            "worker did not drain before grace"
        );
        assert_eq!(report.interrupted, 0);
        assert!(!report.ready_work_drained);
        let before = inbox.inspect(&scope).await.unwrap();
        assert_eq!(before.queue.len(), 2);
        assert!(
            before
                .lease
                .is_some_and(|lease| lease.expires_at_ms > inbox.now())
        );

        gate.resume.notify_one();
        gate.committed.notified().await;
        let claim = inbox
            .claim(&scope, Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.entry.envelope.id, EventId("follower".into()));
    }

    #[tokio::test(start_paused = true)]
    async fn confirmed_worker_settlement_conflict_does_not_poison_shutdown_proof() {
        let store = Arc::new(LimitedStore {
            reject_one_settlement: true.into(),
            ..Default::default()
        });
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let input = event(7);
        let scope = input.scope.clone();
        inbox.ingest(input).await.unwrap();
        let runtime = Runtime::new(
            inbox.clone(),
            Pipeline::new(Arc::new(Complete)),
            RuntimeConfig {
                workers: 1,
                poll_interval: Duration::from_millis(50),
                shutdown_grace: Duration::from_secs(1),
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        let report = runtime.run(stop).await.unwrap();
        assert!(report.ready_work_drained);
        let remaining = inbox.inspect(&scope).await.unwrap();
        assert_eq!(remaining.head_attempts, 1);
        assert!(
            remaining
                .lease
                .is_some_and(|lease| lease.expires_at_ms > inbox.now())
        );
        assert!(!store.reject_one_settlement.load(Ordering::Relaxed));
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_drains_due_jobs_after_a_capped_rejection_without_a_head() {
        use crate::scheduler::Status;

        const PAYLOAD_BYTES: usize = 4096;
        let store = Arc::new(LimitedStore {
            // Four payload units in the schedules, plus room to queue one
            // executable occurrence and for metadata, but not two.
            max_inbox_bytes: Some(5 * PAYLOAD_BYTES + 2048),
            ..Default::default()
        });
        let inbox = Inbox::new(
            store,
            InboxConfig {
                max_event_bytes: PAYLOAD_BYTES + 2048,
                ..Default::default()
            },
        )
        .unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        let scope = event(1).scope;
        for (id, units) in [("first", 2), ("second", 1), ("third", 1)] {
            scheduler
                .schedule(
                    &scope,
                    Schedule::once(
                        JobId(id.into()),
                        "job".into(),
                        serde_json::Value::String("a".repeat(units * PAYLOAD_BYTES)),
                        0,
                    ),
                )
                .await
                .unwrap();
        }
        let runtime = Runtime::new(
            inbox,
            Pipeline::new(Arc::new(Complete)),
            RuntimeConfig {
                workers: 1,
                poll_interval: Duration::from_secs(10),
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();

        assert!(runtime.run(stop).await.unwrap().ready_work_drained);
        assert!(matches!(
            scheduler
                .status(&scope, &JobId("first".into()))
                .await
                .unwrap(),
            Some(Status::Rejected { .. })
        ));
        for id in ["second", "third"] {
            assert_eq!(
                scheduler.status(&scope, &JobId(id.into())).await.unwrap(),
                Some(Status::Complete { completed: 1 }),
            );
        }
    }

    struct SignalScheduled(Arc<Notify>);

    #[async_trait]
    impl Handler for SignalScheduled {
        async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
            if context.job_id.is_some() {
                self.0.notify_one();
            }
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_due_job_blocked_by_a_full_scope_runs_without_another_index_traversal() {
        let store = Arc::new(LimitedStore::default());
        let inbox = Inbox::new(
            store.clone(),
            InboxConfig {
                capacity_per_scope: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let input = event(1);
        let scope = input.scope.clone();
        inbox.ingest(input).await.unwrap();
        let job = JobId("overdue".into());
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        scheduler
            .schedule(
                &scope,
                Schedule::once(job.clone(), "overdue".into(), serde_json::Value::Null, 0),
            )
            .await
            .unwrap();
        let started = Arc::new(Notify::new());
        let runtime = Runtime::new(
            inbox,
            Pipeline::new(Arc::new(SignalScheduled(started.clone()))),
            RuntimeConfig {
                workers: 1,
                ready_capacity: 1,
                poll_interval: Duration::from_secs(60),
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        let worker = tokio::spawn(runtime.run(stop.clone()));
        tokio::time::timeout(Duration::from_secs(1), started.notified())
            .await
            .unwrap();
        assert_eq!(store.ready_traversals.load(Ordering::Relaxed), 1);
        stop.cancel();
        assert!(worker.await.unwrap().unwrap().ready_work_drained);
        assert_eq!(
            scheduler.status(&scope, &job).await.unwrap(),
            Some(crate::scheduler::Status::Complete { completed: 1 }),
        );
    }

    struct RecordWakeups {
        retry: EventId,
        due: Deadline,
        completed: tokio::sync::mpsc::UnboundedSender<(Scope, Instant)>,
    }

    #[async_trait]
    impl Handler for RecordWakeups {
        async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
            if context.envelope.id == self.retry && context.attempt == 1 {
                return Err(HandlerError::Retry {
                    message: "wait for deadline".into(),
                    schedule: RetrySchedule::At(self.due),
                });
            }
            self.completed
                .send((context.envelope.scope.clone(), Instant::now()))
                .unwrap();
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn runtime_wakes_for_retries_and_jobs_without_shifting_the_external_poll() {
        let store = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let start = Instant::now();
        let retry_due = inbox.clock.deadline_after(Duration::from_secs(2));
        let job_due = inbox.clock.deadline_after(Duration::from_secs(4));
        let mut retry = event(1);
        retry.id = EventId("retry-once".into());
        let retry_scope = retry.scope.clone();
        let retry_id = retry.id.clone();
        inbox.ingest(retry).await.unwrap();
        let job_scope = event(2).scope;
        Scheduler::new(inbox.clone(), Default::default())
            .unwrap()
            .schedule(
                &job_scope,
                Schedule::once(
                    JobId("due".into()),
                    "wake up".into(),
                    serde_json::Value::Null,
                    job_due,
                ),
            )
            .await
            .unwrap();
        let (completed, mut completions) = tokio::sync::mpsc::unbounded_channel();
        let poll_interval = Duration::from_secs(60);
        let runtime = Runtime::new(
            inbox.clone(),
            Pipeline::new(Arc::new(RecordWakeups {
                retry: retry_id,
                due: Deadline::from_millis(u128::from(retry_due)),
                completed,
            })),
            RuntimeConfig {
                workers: 1,
                ready_capacity: 1,
                poll_interval,
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        let worker = tokio::spawn(runtime.run(stop.clone()));
        for (scope, due) in [(retry_scope, retry_due), (job_scope, job_due)] {
            let expected = inbox.transition_instant(due).unwrap();
            let (handled, observed) =
                tokio::time::timeout_at(expected + Duration::from_millis(20), completions.recv())
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(handled, scope);
            assert!(observed >= expected);
        }
        // A separate inbox shares the index but cannot notify this runtime.
        tokio::time::sleep(Duration::from_millis(25)).await;
        let external = Inbox::new(store, Default::default()).unwrap();
        let mail = event(3);
        let external_scope = mail.scope.clone();
        external.ingest(mail).await.unwrap();
        let expected = start + poll_interval;
        let (handled, observed) =
            tokio::time::timeout_at(expected + Duration::from_millis(20), completions.recv())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(handled, external_scope);
        assert!(observed >= expected);
        stop.cancel();
        assert!(worker.await.unwrap().unwrap().ready_work_drained);
    }

    #[tokio::test(start_paused = true)]
    async fn retry_and_hold_dispatch_do_not_restart_the_ready_index_scan() {
        struct RejectOnce {
            due: Option<Deadline>,
            release_first: Notify,
            retried: Notify,
        }
        #[async_trait]
        impl Handler for RejectOnce {
            async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
                if context.attempt == 1 {
                    self.release_first.notified().await;
                    return Err(match self.due {
                        Some(at) => HandlerError::Retry {
                            message: "back off".into(),
                            schedule: RetrySchedule::At(at),
                        },
                        None => HandlerError::Rejected("hold".into()),
                    });
                }
                self.retried.notify_one();
                Ok(())
            }
        }

        for (delay, interrupted) in [
            (Some(Duration::ZERO), false),
            (Some(Duration::from_secs(2)), false),
            (None, false),
            (None, true),
        ] {
            let store = Arc::new(LimitedStore {
                gate: ScanGate {
                    continuation_only: true,
                    ..Default::default()
                },
                ..Default::default()
            });
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let input = event(1);
            let scope = input.scope.clone();
            inbox.ingest(input).await.unwrap();
            if interrupted {
                inbox
                    .claim(&scope, Duration::from_millis(50))
                    .await
                    .unwrap()
                    .unwrap();
                tokio::time::advance(Duration::from_millis(100)).await;
            }
            let due = delay.map(|delay| inbox.clock.deadline_after(delay));
            let handler = Arc::new(RejectOnce {
                due: due.map(|at| Deadline::from_millis(u128::from(at))),
                release_first: Notify::new(),
                retried: Notify::new(),
            });
            let runtime = Runtime::new(
                inbox.clone(),
                Pipeline::new(handler.clone()),
                RuntimeConfig {
                    workers: 1,
                    ready_capacity: 1,
                    max_attempts: if interrupted { 1 } else { 2 },
                    poll_interval: Duration::from_secs(60),
                    ..Default::default()
                },
            )
            .unwrap();
            let ingress = runtime.ingress();
            let stop = CancellationToken::new();
            store.gate.arm.store(true, Ordering::Relaxed);
            let worker = tokio::spawn(runtime.run(stop.clone()));
            store.gate.sampled.notified().await;
            store.gate.resume.notify_one();
            handler.release_first.notify_one();
            tokio::time::sleep(Duration::from_millis(25)).await;
            assert_eq!(store.ready_traversals.load(Ordering::Relaxed), 1);
            let health = ingress.health();
            assert_eq!(health.retried, u64::from(due.is_some()));
            assert_eq!(health.held, u64::from(due.is_none()));
            if let Some(at) = due {
                let partition = inbox.inspect(&scope).await.unwrap();
                if delay == Some(Duration::ZERO) {
                    assert_eq!(
                        partition.receipts.front().unwrap().outcome,
                        ReceiptOutcome::Completed
                    );
                } else {
                    assert_eq!(partition.head_attempts, 1);
                    assert_eq!(partition.queue[0].not_before_ms, at);
                    let expected = inbox.transition_instant(at).unwrap();
                    tokio::time::timeout_at(
                        expected + Duration::from_millis(20),
                        handler.retried.notified(),
                    )
                    .await
                    .unwrap();
                    assert!(Instant::now() >= expected);
                }
            } else {
                let partition = inbox.inspect(&scope).await.unwrap();
                let held = partition.held_head().unwrap();
                assert_eq!(partition.head_attempts, 1);
                if interrupted {
                    assert!(
                        held.entry
                            .last_error
                            .as_deref()
                            .unwrap()
                            .contains("attempt limit")
                    );
                }
            }
            stop.cancel();
            assert!(worker.await.unwrap().unwrap().ready_work_drained);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn recurrence_wakes_after_completion_without_an_immediate_rescan() {
        use crate::scheduler::{Recurrence, Status};

        let store = Arc::new(LimitedStore {
            gate: ScanGate {
                continuation_only: true,
                ..Default::default()
            },
            ..Default::default()
        });
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let scope = event(1).scope;
        let id = JobId("recurring".into());
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        let due = inbox.now();
        let mut schedule =
            Schedule::once(id.clone(), "recurring".into(), serde_json::Value::Null, due);
        schedule.recurrence = Recurrence::FixedRate(NonZeroU64::new(1_000).unwrap());
        scheduler.schedule(&scope, schedule).await.unwrap();
        let next = inbox.transition_instant(due + 1_000).unwrap();
        #[derive(Default)]
        struct GatedRecurrence {
            entered: std::sync::atomic::AtomicBool,
            release_first: Notify,
            ran: Notify,
        }
        #[async_trait]
        impl Handler for GatedRecurrence {
            async fn handle(&self, _: &Context) -> Result<(), HandlerError> {
                if !self.entered.swap(true, Ordering::Relaxed) {
                    self.release_first.notified().await;
                }
                self.ran.notify_one();
                Ok(())
            }
        }
        let handler = Arc::new(GatedRecurrence::default());
        let runtime = Runtime::new(
            inbox,
            Pipeline::new(handler.clone()),
            RuntimeConfig {
                workers: 1,
                ready_capacity: 1,
                poll_interval: Duration::from_secs(60),
                ..Default::default()
            },
        )
        .unwrap();
        // Sample the tail while the first job is still queued or leased.
        store.gate.arm.store(true, Ordering::Relaxed);
        let stop = CancellationToken::new();
        let worker = tokio::spawn(runtime.run(stop.clone()));
        store.gate.sampled.notified().await;
        store.gate.resume.notify_one();
        handler.release_first.notify_one();
        handler.ran.notified().await;
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(store.ready_traversals.load(Ordering::Relaxed), 1);
        assert_eq!(
            scheduler.status(&scope, &id).await.unwrap(),
            Some(Status::Scheduled {
                due_at_ms: due + 1_000
            })
        );
        tokio::time::timeout_at(next + Duration::from_millis(20), handler.ran.notified())
            .await
            .unwrap();
        assert!(Instant::now() >= next);
        stop.cancel();
        assert!(worker.await.unwrap().unwrap().ready_work_drained);
    }

    #[tokio::test(start_paused = true)]
    async fn runtime_promotes_a_schedule_hidden_behind_a_live_lease() {
        use crate::scheduler::Status;

        for store in [
            Arc::new(MemoryStore::default()) as Arc<dyn Store>,
            Arc::new(LimitedStore::default()) as Arc<dyn Store>,
        ] {
            let inbox = Inbox::new(store, Default::default()).unwrap();
            let claim = full_with_overdue_job(&inbox, 1).await;
            let scope = &claim.entry.envelope.scope;
            let id = JobId("later".into());
            let due = inbox.clock.deadline_after(Duration::from_millis(250));
            let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
            scheduler
                .schedule(
                    scope,
                    Schedule::once(id.clone(), "later".into(), serde_json::Value::Null, due),
                )
                .await
                .unwrap();
            let check_at = inbox.transition_instant(due).unwrap() + Duration::from_millis(20);
            let runtime = Runtime::new(
                inbox.clone(),
                Pipeline::new(Arc::new(Complete)),
                RuntimeConfig {
                    poll_interval: Duration::from_secs(60),
                    ..Default::default()
                },
            )
            .unwrap();
            let stop = CancellationToken::new();
            let worker = tokio::spawn(runtime.run(stop.clone()));
            tokio::time::sleep_until(check_at).await;
            assert_eq!(
                scheduler.status(scope, &id).await.unwrap(),
                Some(Status::Queued)
            );
            assert!(inbox.inspect(scope).await.unwrap().lease.is_some());
            stop.cancel();
            assert!(worker.await.unwrap().unwrap().ready_work_drained);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_drains_a_lease_that_expires_during_the_last_scan() {
        let store = Arc::new(LimitedStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let input = event(1);
        let scope = input.scope.clone();
        inbox.ingest(input).await.unwrap();
        inbox
            .claim(&scope, Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        let runtime = Runtime::new(
            inbox.clone(),
            Pipeline::new(Arc::new(Complete)),
            RuntimeConfig {
                poll_interval: Duration::from_secs(10),
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        store
            .gate
            .arm
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let worker = tokio::spawn(runtime.run(stop));
        store.gate.sampled.notified().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        store.gate.resume.notify_one();

        assert!(worker.await.unwrap().unwrap().ready_work_drained);
        let inbox = inbox.inspect(&scope).await.unwrap();
        assert!(inbox.queue.is_empty());
        assert_eq!(
            inbox.receipts.front().unwrap().outcome,
            ReceiptOutcome::Completed
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_drains_a_retry_while_the_final_index_probe_is_stalled() {
        let store = Arc::new(LimitedStore {
            gate: ScanGate {
                probe_only: true,
                ..Default::default()
            },
            ..Default::default()
        });
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let input = event(1);
        let scope = input.scope.clone();
        inbox.ingest(input).await.unwrap();
        let claim = inbox
            .claim(&scope, Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        inbox
            .fail(
                &claim,
                "retry",
                Some(RetrySchedule::After(Duration::from_secs(2))),
            )
            .await
            .unwrap();
        // Gate the final probe after it samples the index but before it returns.
        let runtime = Runtime::new(
            inbox.clone(),
            Pipeline::new(Arc::new(Complete)),
            RuntimeConfig {
                poll_interval: Duration::from_secs(10),
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        store
            .gate
            .arm
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let worker = tokio::spawn(runtime.run(stop));
        store.gate.sampled.notified().await;
        tokio::time::advance(Duration::from_secs(3)).await;
        // A known deadline must wake discovery without this read returning.

        assert!(worker.await.unwrap().unwrap().ready_work_drained);
        let partition = inbox.inspect(&scope).await.unwrap();
        assert!(partition.queue.is_empty());
        assert_eq!(
            partition.receipts.front().unwrap().outcome,
            ReceiptOutcome::Completed
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_rediscovers_local_work_while_the_final_index_probe_is_stalled() {
        let store = Arc::new(LimitedStore {
            gate: ScanGate {
                arm: true.into(),
                probe_only: true,
                ..Default::default()
            },
            ..Default::default()
        });
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let runtime = Runtime::new(
            inbox.clone(),
            Pipeline::new(Arc::new(Complete)),
            RuntimeConfig {
                poll_interval: Duration::from_secs(60),
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        let worker = tokio::spawn(runtime.run(stop));
        store.gate.sampled.notified().await;
        let input = event(1);
        let scope = input.scope.clone();
        inbox.ingest(input).await.unwrap();

        assert!(worker.await.unwrap().unwrap().ready_work_drained);
        let partition = inbox.inspect(&scope).await.unwrap();
        assert!(partition.queue.is_empty());
        assert_eq!(
            partition.receipts.front().unwrap().outcome,
            ReceiptOutcome::Completed
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_retries_a_transient_final_probe_without_rescanning() {
        let store = Arc::new(LimitedStore {
            probe_errors: Mutex::new(VecDeque::from([(
                StoreError::Unavailable("probe lost its connection".into()),
                Duration::ZERO,
            )])),
            ..Default::default()
        });
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let runtime = Runtime::new(
            inbox,
            Pipeline::new(Arc::new(Complete)),
            RuntimeConfig {
                poll_interval: Duration::from_secs(60),
                shutdown_grace: Duration::from_secs(1),
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        assert!(runtime.run(stop).await.unwrap().ready_work_drained);
        assert_eq!(store.ready_traversals.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_retries_incomplete_discovery_before_the_next_external_poll() {
        for scan_fails in [true, false] {
            let store = Arc::new(LimitedStore::default());
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let scope = event(7).scope;
            let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
            schedule_due(&scheduler, &scope).await;
            let error = StoreError::Unavailable("test discovery connection lost".into());
            if scan_fails {
                *store.ready_scan_error.lock().unwrap() = Some(error);
            } else {
                *store.inbox_batch_error.lock().unwrap() = Some(error);
            }
            let grace = Duration::from_secs(1);
            let runtime = Runtime::new(
                inbox.clone(),
                Pipeline::new(Arc::new(Complete)),
                RuntimeConfig {
                    workers: 1,
                    poll_interval: Duration::from_secs(60),
                    shutdown_grace: grace,
                    ..Default::default()
                },
            )
            .unwrap();
            let stop = CancellationToken::new();
            stop.cancel();
            let started = Instant::now();
            assert!(runtime.run(stop).await.unwrap().ready_work_drained);
            assert!(Instant::now() > started && Instant::now() < started + grace);
            assert!(inbox.inspect(&scope).await.unwrap().queue.is_empty());
        }
    }

    #[tokio::test]
    async fn payment_scan_uses_state_batches_when_full_records_cannot_be_read() {
        use crate::{
            event::{RawFormat, RawUpdate},
            model::MessageId,
            payment::{
                Charge, Payment, Refunded,
                ledger::{Config, Error, Ledger, Progress, Summary},
            },
        };

        let store = Arc::new(LimitedStore {
            max_states: Some(1),
            reject_record_reads: true.into(),
            ..Default::default()
        });
        let ledger = Ledger::new(
            store,
            Config {
                max_bytes: 256 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let cancel = CancellationToken::new();
        let mut expected = Vec::new();
        for (i, (charge, raw_len)) in [
            ("alpha", 96 * 1024),
            ("beta", 96 * 1024),
            ("too-large", 128 * 1024),
        ]
        .into_iter()
        .enumerate()
        {
            let mut envelope = event(i as i64 + 1);
            envelope.event = Event::Payment {
                id: MessageId(i as i32 + 1),
                sender: None,
                payment: Box::new(Payment::Refunded(Refunded {
                    currency: "XTR".into(),
                    total_amount: 1,
                    payload: None,
                    charge: Charge {
                        telegram: charge.into(),
                        provider: None,
                    },
                    peer: None,
                })),
                edited: false,
                outgoing: false,
            };
            let bytes = bytes::Bytes::from(format!(r#"{{"evidence":"{}"}}"#, "s".repeat(raw_len)));
            envelope.raw = Some(RawUpdate {
                format: RawFormat::BotApi,
                bytes: bytes.clone(),
            });
            let result = ledger.observe(&envelope, &cancel).await;
            if charge == "too-large" {
                assert!(matches!(result, Err(Error::Capacity)));
                continue;
            }
            let saved = result.unwrap();
            assert_eq!(saved.observations[0].raw.as_ref().unwrap().bytes, bytes);
            expected.push((
                saved.key.partition().unwrap().storage_key(),
                Summary {
                    key: saved.key,
                    revision: 0,
                    progress: Progress::Refunded,
                },
            ));
        }
        expected.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let page = ledger.scan(BotId(1), None, 4, &cancel).await.unwrap();
        let entries: Vec<_> = expected.into_iter().map(|(_, saved)| saved).collect();
        assert_eq!(page.entries, entries);
        assert!(page.next.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn payment_admission_cannot_commit_after_its_storage_deadline() {
        use crate::{
            model::MessageId,
            payment::{
                Charge, Payment, Refunded,
                ledger::{Config, Error, Key, Ledger},
            },
        };
        let store = Arc::new(LimitedStore::default());
        let timeout = Duration::from_secs(1);
        let ledger = Ledger::new(
            store.clone(),
            Config {
                io_timeout: timeout,
                ..Default::default()
            },
        )
        .unwrap();
        let cancel = CancellationToken::new();
        for existing in [false, true] {
            let charge = if existing { "append" } else { "insert" };
            let refund = |id| {
                let mut envelope = event(1);
                envelope.id = EventId(format!("payment-{charge}-{id}"));
                envelope.event = Event::Payment {
                    id: MessageId(id),
                    sender: None,
                    payment: Box::new(Payment::Refunded(Refunded {
                        currency: "XTR".into(),
                        total_amount: 1,
                        payload: None,
                        charge: Charge {
                            telegram: charge.into(),
                            provider: None,
                        },
                        peer: None,
                    })),
                    edited: false,
                    outgoing: false,
                };
                envelope
            };
            let next = refund(2);
            let key = Key::from_envelope(&next).unwrap();
            let before = if existing {
                Some(ledger.observe(&refund(1), &cancel).await.unwrap())
            } else {
                None
            };
            let gate = Arc::new(DispatchedWriteGate::default());
            let slot = if existing {
                &store.state_write_gate
            } else {
                &store.admission_write_gate
            };
            *slot.lock().unwrap() = Some(gate.clone());
            let write = ledger.observe(&next, &cancel);
            tokio::pin!(write);
            tokio::select! {
                _ = gate.dispatched.notified() => {},
                result = &mut write => panic!("admission did not reach the backend: {result:?}"),
            }
            tokio::time::advance(timeout).await;
            assert!(matches!(write.await, Err(Error::IoTimeout)));
            gate.resume.notify_one();
            gate.committed.notified().await;
            assert_eq!(ledger.inspect(&key, &cancel).await.unwrap(), before);
            let retried = ledger.observe(&next, &cancel).await.unwrap();
            assert_eq!(retried.revision, u64::from(existing));
            assert_eq!(retried.observations.last(), Some(&next));
        }
    }

    fn payment_observation(charge: &str) -> Envelope {
        use crate::{
            model::{MessageId, Peer},
            payment::{Charge, Payment, Received},
        };
        let mut envelope = event(1);
        envelope.event = Event::Payment {
            id: MessageId(1),
            sender: Some(Peer::User(1)),
            payment: Box::new(Payment::Received(Received {
                currency: "XTR".into(),
                total_amount: 1,
                payload: bytes::Bytes::from_static(b"order"),
                charge: Charge {
                    telegram: charge.into(),
                    provider: None,
                },
                shipping_option_id: None,
                order_info: None,
                recurring: false,
                first_recurring: false,
                subscription_until: None,
            })),
            edited: false,
            outgoing: false,
        };
        envelope
    }

    #[tokio::test]
    async fn payment_admission_uses_validated_message_protocol_without_raw_bytes() {
        use crate::{
            business,
            event::{MessageMetadata, RawFormat, RawUpdate},
            model::{MessageId, Target},
            payment::ledger::{Error, Ledger},
        };

        let ledger = Ledger::new(Arc::new(MemoryStore::default()), Default::default()).unwrap();
        let cancel = CancellationToken::new();
        let mut envelope = payment_observation("shared-charge");
        let Target::Chat {
            peer,
            business_connection,
            ..
        } = &mut envelope.scope.target
        else {
            panic!("expected a chat scope");
        };
        let peer = *peer;
        *business_connection = Some("shared-connection".into());
        assert!(matches!(
            ledger.observe(&envelope, &cancel).await,
            Err(Error::Invalid)
        ));

        for (business, matching_wire, conflicting_wire) in [
            (
                business::Id::BotApi("shared-connection".into()),
                RawFormat::BotApi,
                RawFormat::Mtproto { layer: 1 },
            ),
            (
                business::Id::Mtproto("shared-connection".into()),
                RawFormat::Mtproto { layer: 1 },
                RawFormat::BotApi,
            ),
        ] {
            envelope.raw = None;
            envelope.message_metadata = Some(Box::new(MessageMetadata {
                protocol: business.protocol(),
                peer,
                id: MessageId(1),
                ephemeral_receiver: None,
                date: 1,
                edit_date: None,
                suggested_post: None,
                paid_post: None,
                reply: None,
                media: None,
                keyboard: None,
                rich: None,
                forward: None,
            }));
            let saved = ledger.observe(&envelope, &cancel).await.unwrap();
            assert_eq!(saved.key.business.as_ref(), Some(&business));
            assert_eq!(saved.observations, [envelope.clone()]);
            assert_eq!(
                ledger.inspect(&saved.key, &cancel).await.unwrap().as_ref(),
                Some(&saved)
            );

            let raw = |format| {
                Some(RawUpdate {
                    format,
                    bytes: bytes::Bytes::from_static(b"evidence"),
                })
            };
            envelope.raw = raw(conflicting_wire);
            assert!(matches!(
                ledger.observe(&envelope, &cancel).await,
                Err(Error::Invalid)
            ));
            envelope.raw = raw(matching_wire);
            assert_eq!(ledger.observe(&envelope, &cancel).await.unwrap(), saved);
            envelope.message_metadata = None;
            assert_eq!(ledger.observe(&envelope, &cancel).await.unwrap(), saved);
        }
        assert_eq!(
            ledger
                .scan(envelope.scope.bot, None, 4, &cancel)
                .await
                .unwrap()
                .entries
                .len(),
            2
        );
    }

    async fn approved_payment(
        ledger: &crate::payment::ledger::Ledger,
        charge: &str,
        cancel: &CancellationToken,
    ) -> crate::payment::ledger::Key {
        use crate::payment::ledger::{Action, Approval, Expected, Product};

        let envelope = payment_observation(charge);
        let observed = ledger.observe(&envelope, cancel).await.unwrap();
        let action = |kind: &str| Action {
            kind: kind.into(),
            data: serde_json::Value::Null,
        };
        ledger
            .approve(
                &observed.key,
                observed.revision,
                &Approval {
                    expected: Expected {
                        product: Product::Invoice,
                        payer: UserId(1),
                        currency: "XTR".into(),
                        total_amount: 1,
                        payload: bytes::Bytes::from_static(b"order"),
                    },
                    grant: action("grant"),
                    revoke: action("revoke"),
                },
                cancel,
            )
            .await
            .unwrap();
        observed.key
    }

    fn applied_grant(operation: OperationId) -> crate::payment::ledger::Receipt {
        crate::payment::ledger::Receipt {
            operation,
            reference: "granted".into(),
            data: serde_json::json!({"items": [{"kind": "credit", "amount": 1}], "adjustment": -0.0}),
        }
    }

    struct GrantProvider<F>(F);

    #[async_trait]
    impl<F: Fn(OperationId) -> crate::payment::ledger::Outcome + Send + Sync>
        crate::payment::ledger::Fulfillment for GrantProvider<F>
    {
        async fn execute(
            &self,
            delivery: &crate::payment::ledger::Delivery<'_>,
            _: &CancellationToken,
        ) -> crate::payment::ledger::Outcome {
            assert_eq!(delivery.phase, crate::payment::ledger::Phase::Grant);
            (self.0)(delivery.operation)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn payment_fulfillment_keeps_definitive_claim_and_outcome_acks_crossing_the_cutoff() {
        use crate::payment::ledger::{Config, Ledger, Progress};

        let store = Arc::new(LimitedStore::default());
        let timeout = Duration::from_secs(1);
        let ledger = Ledger::new(
            store.clone(),
            Config {
                io_timeout: timeout,
                ..Default::default()
            },
        )
        .unwrap();
        let cancel = CancellationToken::new();
        let key = approved_payment(&ledger, "late-ack", &cancel).await;
        let scope = key.partition().unwrap();
        *store.state_write_ack_elapsed.lock().unwrap() = Some(timeout);
        let calls = AtomicUsize::new(0);
        let provider = GrantProvider(|operation| {
            calls.fetch_add(1, Ordering::Relaxed);
            *store.state_write_ack_elapsed.lock().unwrap() = Some(timeout);
            // The provider has finished; the backend can write the outcome,
            // but a fresh read of this charge would stall until timeout.
            *store.state_read_gate.lock().unwrap() =
                Some((scope.clone(), Arc::new(ScanGate::default())));
            Ok(applied_grant(operation))
        });

        let settled = ledger.drive(&key, &provider, &cancel).await.unwrap();
        store.state_read_gate.lock().unwrap().take();
        assert_eq!(settled.progress(), Progress::Granted);
        assert_eq!(
            ledger.inspect(&key, &cancel).await.unwrap(),
            Some(settled.clone())
        );
        assert_eq!(
            ledger.drive(&key, &provider, &cancel).await.unwrap(),
            settled
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn payment_fulfillment_reuses_only_a_matching_concurrent_resolution() {
        use crate::payment::ledger::{Error, Ledger, Pending, Phase, Progress, Resolution};

        let store = Arc::new(LimitedStore::default());
        let ledger = Ledger::new(store.clone(), Default::default()).unwrap();
        let cancel = CancellationToken::new();
        for matches in [true, false] {
            let charge = if matches {
                "same-outcome"
            } else {
                "different-outcome"
            };
            let key = approved_payment(&ledger, charge, &cancel).await;
            let gate = Arc::new(DispatchedWriteGate::default());
            let provider = GrantProvider(|operation| {
                *store.state_write_gate.lock().unwrap() = Some(gate.clone());
                Ok(applied_grant(operation))
            });
            let drive = ledger.drive(&key, &provider, &cancel);
            tokio::pin!(drive);
            tokio::select! {
                _ = gate.dispatched.notified() => {},
                result = &mut drive => panic!("outcome did not reach the backend: {result:?}"),
            }
            let before = ledger.inspect(&key, &cancel).await.unwrap().unwrap();
            let Progress::Pending(Pending::InFlight {
                phase: Phase::Grant,
                attempt,
            }) = before.progress()
            else {
                panic!("expected a live grant attempt");
            };
            let mut receipt = applied_grant(key.operation(Phase::Grant).unwrap());
            if !matches {
                receipt.data["adjustment"] = serde_json::json!(0.0);
            }
            let resolved = ledger
                .resolve(
                    &key,
                    Phase::Grant,
                    attempt,
                    Resolution::Applied(receipt),
                    &cancel,
                )
                .await
                .unwrap();
            gate.resume.notify_one();
            let result = drive.await;
            if matches {
                assert_eq!(result.unwrap(), resolved);
            } else {
                use crate::payment::ledger::Status;
                let Err(Error::OutcomeNotStored {
                    key: proposed_key,
                    phase,
                    attempt: proposed_attempt,
                    status,
                    source,
                }) = result
                else {
                    panic!("expected the competing resolution to win");
                };
                assert!(matches!(*source, Error::Conflict));
                assert_eq!(*proposed_key, key);
                assert_eq!(phase, Phase::Grant);
                assert_eq!(proposed_attempt, attempt);
                let Status::Applied(proposed) = *status else {
                    panic!("expected the original provider receipt");
                };
                assert_eq!(*proposed, applied_grant(key.operation(phase).unwrap()));
            }
            assert_eq!(ledger.inspect(&key, &cancel).await.unwrap(), Some(resolved));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn payment_fulfillment_retries_settlement_after_evidence_arrives() {
        use crate::payment::ledger::{Ledger, Phase, Status};

        let store = Arc::new(LimitedStore::default());
        let ledger = Ledger::new(store.clone(), Default::default()).unwrap();
        let cancel = CancellationToken::new();
        let key = approved_payment(&ledger, "additional-evidence", &cancel).await;
        let gate = Arc::new(DispatchedWriteGate::default());
        let provider = GrantProvider(|operation| {
            *store.state_write_gate.lock().unwrap() = Some(gate.clone());
            Ok(applied_grant(operation))
        });
        let drive = ledger.drive(&key, &provider, &cancel);
        tokio::pin!(drive);
        tokio::select! {
            _ = gate.dispatched.notified() => {},
            result = &mut drive => panic!("outcome did not reach the backend: {result:?}"),
        }

        let before = ledger.inspect(&key, &cancel).await.unwrap().unwrap();
        let mut evidence = before.observations[0].clone();
        evidence.id = EventId("additional-payment-confirmation".into());
        let observed = ledger.observe(&evidence, &cancel).await.unwrap();
        gate.resume.notify_one();
        let settled = drive.await.unwrap();
        assert_eq!(settled.revision, observed.revision + 1);
        assert_eq!(settled.observations.last(), Some(&evidence));
        let Status::Applied(receipt) = &settled.grant.as_ref().unwrap().status else {
            panic!("expected a committed grant");
        };
        assert_eq!(
            receipt.as_ref(),
            &applied_grant(key.operation(Phase::Grant).unwrap())
        );
        assert_eq!(ledger.inspect(&key, &cancel).await.unwrap(), Some(settled));
    }

    #[tokio::test(start_paused = true)]
    async fn payment_fulfillment_distinguishes_a_definite_abort_from_a_lost_ack() {
        use crate::payment::ledger::{Error, Ledger, Progress, Status};

        let store = Arc::new(LimitedStore::default());
        let ledger = Ledger::new(store.clone(), Default::default()).unwrap();
        let cancel = CancellationToken::new();
        for (charge, fault) in [
            ("aborted-settlement", StateWriteFault::Abort),
            ("lost-settlement-ack", StateWriteFault::LoseAck),
        ] {
            let key = approved_payment(&ledger, charge, &cancel).await;
            let calls = AtomicUsize::new(0);
            let provider = GrantProvider(|operation| {
                calls.fetch_add(1, Ordering::Relaxed);
                *store.state_write_fault.lock().unwrap() = Some(fault);
                Ok(applied_grant(operation))
            });
            let result = ledger.drive(&key, &provider, &cancel).await;
            let durable = ledger.inspect(&key, &cancel).await.unwrap().unwrap();
            assert_eq!(durable.progress(), Progress::Granted);
            match fault {
                StateWriteFault::Abort => assert_eq!(result.unwrap(), durable),
                StateWriteFault::LoseAck => {
                    let Err(Error::OutcomeNotStored {
                        attempt,
                        status,
                        source,
                        ..
                    }) = result
                    else {
                        panic!("an unknown write outcome must be surfaced to recovery");
                    };
                    assert!(matches!(*source, Error::Store(StoreError::Unavailable(_))));
                    assert!(matches!(*status, Status::Applied(_)));
                    assert_eq!(durable.grant.as_ref().unwrap().token, attempt);
                }
            }
            assert_eq!(calls.load(Ordering::Relaxed), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn payment_fulfillment_scan_shows_unsettled_attempts_during_a_hold() {
        use crate::payment::{
            Payment,
            ledger::{Failure, Ledger, Pending, Phase, Progress, Resolution},
        };

        let store = Arc::new(LimitedStore::default());
        let ledger = Ledger::new(store.clone(), Default::default()).unwrap();
        let cancel = CancellationToken::new();
        let key = approved_payment(&ledger, "held-in-flight", &cancel).await;
        let gate = Arc::new(DispatchedWriteGate::default());
        let calls = AtomicUsize::new(0);
        let provider = GrantProvider(|_| {
            calls.fetch_add(1, Ordering::Relaxed);
            *store.state_write_gate.lock().unwrap() = Some(gate.clone());
            Err(Failure::Uncertain)
        });
        let drive = ledger.drive(&key, &provider, &cancel);
        tokio::pin!(drive);
        tokio::select! {
            _ = gate.dispatched.notified() => {},
            result = &mut drive => panic!("outcome did not reach the backend: {result:?}"),
        }
        let before = ledger.inspect(&key, &cancel).await.unwrap().unwrap();
        let attempt = before.grant.as_ref().unwrap().token;
        let mut disputed = before.observations[0].clone();
        let Event::Payment { payment, .. } = &mut disputed.event else {
            panic!("expected a payment");
        };
        let Payment::Received(payment) = payment.as_mut() else {
            panic!("expected a successful payment");
        };
        payment.total_amount += 1;
        ledger.observe(&disputed, &cancel).await.unwrap();
        let page = ledger.scan(key.bot, None, 4, &cancel).await.unwrap();
        assert_eq!(
            page.entries[0].progress,
            Progress::Held {
                pending: Some(Pending::InFlight {
                    phase: Phase::Grant,
                    attempt
                }),
            }
        );

        gate.resume.notify_one();
        let settled = drive.await.unwrap();
        let page = ledger.scan(key.bot, None, 4, &cancel).await.unwrap();
        assert_eq!(page.entries[0].revision, settled.revision);
        assert_eq!(
            page.entries[0].progress,
            Progress::Held {
                pending: Some(Pending::Uncertain {
                    phase: Phase::Grant,
                    attempt
                }),
            }
        );
        let resolved = ledger
            .resolve(
                &key,
                Phase::Grant,
                attempt,
                Resolution::NotApplied {
                    retry_at: Default::default(),
                },
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(resolved.progress(), Progress::Held { pending: None });
        assert_eq!(
            ledger.drive(&key, &provider, &cancel).await.unwrap(),
            resolved
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn payment_fulfillment_recovery_preserves_the_original_retry_deadline() {
        use crate::payment::ledger::{
            Config, Error, Failure, Ledger, Phase, Progress, Resolution, Status,
        };

        let store = Arc::new(LimitedStore::default());
        let io_timeout = Duration::from_secs(1);
        let retry_after = Duration::from_secs(10);
        let ledger = Ledger::new(
            store.clone(),
            Config {
                io_timeout,
                ..Default::default()
            },
        )
        .unwrap();
        let cancel = CancellationToken::new();
        let key = approved_payment(&ledger, "original-retry", &cancel).await;
        let gate = Arc::new(DispatchedWriteGate::default());
        let provider = GrantProvider(|_| {
            *store.state_write_gate.lock().unwrap() = Some(gate.clone());
            Err(Failure::NotApplied { retry_after })
        });
        let drive = ledger.drive(&key, &provider, &cancel);
        tokio::pin!(drive);
        tokio::select! {
            _ = gate.dispatched.notified() => {},
            result = &mut drive => panic!("outcome did not reach the backend: {result:?}"),
        }
        tokio::time::advance(io_timeout).await;
        let Err(Error::OutcomeNotStored {
            key: saved_key,
            phase,
            attempt,
            status,
            source,
        }) = drive.await
        else {
            panic!("expected an unacknowledged retry");
        };
        assert_eq!(saved_key.as_ref(), &key);
        assert_eq!(phase, Phase::Grant);
        assert!(matches!(*source, Error::IoTimeout));
        let Status::Ready { retry_at } = *status else {
            panic!("expected a definite retry");
        };
        gate.resume.notify_one();
        gate.committed.notified().await;

        let resolved = ledger
            .resolve(
                &key,
                phase,
                attempt,
                Resolution::NotApplied { retry_at },
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(resolved.progress(), Progress::Ready { phase, retry_at });
        let retries = AtomicUsize::new(0);
        let retry = GrantProvider(|operation| {
            retries.fetch_add(1, Ordering::Relaxed);
            Ok(applied_grant(operation))
        });
        let margin = Duration::from_millis(10);
        tokio::time::advance(retry_after - io_timeout - margin).await;
        assert_eq!(ledger.drive(&key, &retry, &cancel).await.unwrap(), resolved);
        assert_eq!(retries.load(Ordering::Relaxed), 0);
        tokio::time::advance(2 * margin).await;
        let granted = ledger.drive(&key, &retry, &cancel).await.unwrap();
        assert_eq!(granted.progress(), Progress::Granted);
        assert_eq!(retries.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn payment_scan_does_not_project_a_state_batch_returned_after_the_deadline() {
        use crate::payment::ledger::{Config, Error, Key, Ledger};

        let elapsed = Duration::from_secs(1);
        let store = Arc::new(LimitedStore {
            state_batch_elapsed: elapsed,
            ..Default::default()
        });
        let bot = BotId(1);
        let scope = Key {
            bot,
            business: None,
            charge: "missing-evidence".into(),
        }
        .partition()
        .unwrap();
        // A valid store row without the required domain payload. A timely
        // scan can report that defect; a late row must not start validation.
        assert!(
            store
                .compare_exchange(&scope, None, &Record::default(), None)
                .await
                .unwrap()
        );
        let cancel = CancellationToken::new();
        let scan = async |io_timeout| {
            Ledger::new(
                store.clone(),
                Config {
                    io_timeout,
                    ..Default::default()
                },
            )
            .unwrap()
            .scan(bot, None, 2, &cancel)
            .await
        };
        assert!(matches!(
            scan(2 * elapsed).await,
            Err(Error::Store(StoreError::Corrupt(_)))
        ));
        assert!(matches!(scan(elapsed).await, Err(Error::IoTimeout)));
    }

    #[tokio::test]
    async fn payment_scan_rejects_a_snapshot_under_the_wrong_charge_partition() {
        use crate::{
            payment::ledger::{Error, Ledger},
            store::State,
        };

        let store = Arc::new(LimitedStore::default());
        let ledger = Ledger::new(store.clone(), Default::default()).unwrap();
        let cancel = CancellationToken::new();
        let key = approved_payment(&ledger, "correct-charge", &cancel).await;
        let snapshot = ledger.inspect(&key, &cancel).await.unwrap().unwrap();
        let mut misplaced = key;
        misplaced.charge = "wrong-charge".into();
        let scope = misplaced.partition().unwrap();
        let record = Record {
            state: State {
                payment_ledger: Some(Box::new(snapshot)),
                ..State::default()
            },
            ..Record::default()
        };
        assert!(
            store
                .compare_exchange(&scope, None, &record, None)
                .await
                .unwrap()
        );
        assert!(matches!(
            ledger.scan(misplaced.bot, None, 4, &cancel).await,
            Err(Error::Store(StoreError::Corrupt(_)))
        ));
    }

    #[tokio::test]
    async fn payment_scan_continues_when_a_listed_charge_is_no_longer_present() {
        use crate::payment::ledger::Ledger;

        let store = Arc::new(LimitedStore::default());
        let ledger = Ledger::new(store.clone(), Default::default()).unwrap();
        let cancel = CancellationToken::new();
        let a = approved_payment(&ledger, "charge-a", &cancel).await;
        let b = approved_payment(&ledger, "charge-b", &cancel).await;
        let (scopes, cursor) = store.scan(None, 1).await.unwrap().into_parts();
        let first = &scopes[0];
        let remaining = if a.partition().unwrap() == *first {
            b
        } else {
            a
        };
        *store.missing_state_batch_scope.lock().unwrap() = Some(first.clone());

        let page = ledger.scan(remaining.bot, None, 1, &cancel).await.unwrap();
        assert!(page.entries.is_empty());
        assert!(page.next.is_some());
        assert_eq!(page.next, cursor);
        let following = ledger
            .scan(remaining.bot, page.next.as_deref(), 1, &cancel)
            .await
            .unwrap();
        assert_eq!(following.entries[0].key, remaining);
    }

    #[tokio::test]
    async fn join_resume_isolates_corrupt_state_in_manifest_order_without_full_reads() {
        use crate::{
            administration::{JoinDecision, JoinRequestTarget, join_batch},
            model::Peer,
            receipt::Protocol,
            transport::TransportError,
        };

        #[derive(Default)]
        struct Decide(Mutex<Vec<u32>>);

        #[async_trait]
        impl crate::operation::Transport<join_batch::Command> for Decide {
            fn bot(&self) -> BotId {
                BotId(1)
            }

            fn protocol(&self) -> Protocol {
                Protocol::Native
            }

            async fn execute(
                &self,
                command: &join_batch::Command,
                _: &CancellationToken,
            ) -> Result<join_batch::Outcome, TransportError> {
                self.0.lock().unwrap().push(command.index);
                command.outcome(Ok(()))
            }
        }

        let store = Arc::new(LimitedStore {
            max_states: Some(1),
            reject_record_reads: true.into(),
            ..Default::default()
        });
        let batch = join_batch::Batch {
            id: OperationId::default(),
            bot: BotId(1),
            protocol: Protocol::Native,
            decisions: (1..=3)
                .map(|id| join_batch::Decision {
                    target: JoinRequestTarget {
                        bot: BotId(1),
                        protocol: Protocol::Native,
                        chat: Peer::Group(1),
                        user: UserId(id),
                    },
                    decision: JoinDecision::Approve,
                })
                .collect(),
        };
        let cancel = CancellationToken::new();
        let mut encoded = Vec::new();
        crate::codec::binary::append(&batch, &mut encoded, usize::MAX).unwrap();
        let mut config = join_batch::Config {
            steps_per_run: 1,
            max_manifest_bytes: encoded.len() - 1,
            ..Default::default()
        };
        let too_small = join_batch::Journal::new(store.clone(), config.clone()).unwrap();
        assert!(matches!(
            too_small.register(&batch, &cancel).await,
            Err(join_batch::Error::Store(StoreError::Capacity))
        ));
        config.max_manifest_bytes = encoded.len();
        let journal = join_batch::Journal::new(store.clone(), config).unwrap();
        let transport = Decide::default();
        let first = journal.run(&batch, &transport, &cancel).await.unwrap();
        let scope =
            |index| crate::operation::Journal::partition(&batch.command(index).unwrap()).unwrap();
        *store.corrupt_state_batch_scope.lock().unwrap() = Some(scope(0));
        assert!(matches!(
            journal.run(&batch, &transport, &cancel).await,
            Err(join_batch::Error::Operation {
                index: Some(0),
                source: crate::operation::Error::Store(StoreError::Corrupt(_)),
            })
        ));
        assert_eq!(*transport.0.lock().unwrap(), [0]);

        // Corruption after the first unfinished item must not block it.
        // Reporting the remaining states may still find the later corruption.
        *store.corrupt_state_batch_scope.lock().unwrap() = Some(scope(2));
        assert!(matches!(
            journal.run(&batch, &transport, &cancel).await,
            Err(join_batch::Error::Store(StoreError::Corrupt(_)))
        ));
        *store.corrupt_state_batch_scope.lock().unwrap() = None;
        let resumed = journal
            .inspect(batch.bot, batch.id, &cancel)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.acknowledged(), 1);
        assert_eq!(resumed.items[0], first.items[0]);
        assert_eq!(resumed.acknowledged(), 2);
        assert!(resumed.items[2].is_none());
        assert_eq!(*transport.0.lock().unwrap(), [0, 1]);

        let completed = journal.run(&batch, &transport, &cancel).await.unwrap();
        assert!(completed.complete());
        assert_eq!(*transport.0.lock().unwrap(), [0, 1, 2]);
    }

    #[cfg(feature = "archive")]
    #[tokio::test(start_paused = true)]
    async fn archive_does_not_retry_capacity_returned_in_a_poll_after_its_deadline() {
        use crate::store::archive::{self, Config, Error};

        let store = Arc::new(LimitedStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        for user in [1, 2] {
            inbox.ingest(event(user)).await.unwrap();
        }
        let io_timeout = Duration::from_millis(10);
        *store.archive_batch_errors.lock().unwrap() = VecDeque::from([
            (StoreError::BatchCapacity, 2 * io_timeout),
            (
                StoreError::Corrupt("late retry started".into()),
                Duration::ZERO,
            ),
        ]);
        let config = Config {
            io_timeout,
            ..Default::default()
        };
        let result = archive::export(
            store.as_ref(),
            &mut Vec::new(),
            &config,
            &CancellationToken::new(),
        )
        .await;
        assert!(matches!(result, Err(Error::Timeout)));
        assert_eq!(store.archive_batch_errors.lock().unwrap().len(), 1);
    }

    #[cfg(feature = "archive")]
    #[tokio::test(start_paused = true)]
    async fn archive_retries_only_confirmed_aborts_within_the_write_deadline() {
        use crate::store::archive::{self, Config, Error};

        let scope = event(1).scope;
        let source = MemoryStore::default();
        assert!(
            source
                .compare_exchange(&scope, None, &Record::default(), None)
                .await
                .unwrap()
        );
        let config = Config {
            io_timeout: Duration::from_secs(3),
            ..Default::default()
        };
        let cancel = CancellationToken::new();
        let mut bytes = Vec::new();
        archive::export(&source, &mut bytes, &config, &cancel)
            .await
            .unwrap();
        let mut restore = archive::prepare(bytes.as_slice(), &config, &cancel)
            .await
            .unwrap();

        let transient = LimitedStore::default();
        transient
            .archive_write_errors
            .lock()
            .unwrap()
            .push_back((StoreError::Conflict, Duration::ZERO));
        assert_eq!(
            restore.apply(&transient, &cancel).await.unwrap().inserted,
            1
        );
        assert!(transient.load(&scope).await.unwrap().is_some());

        for (fault, elapsed) in [
            (
                StoreError::Unavailable("unknown outcome".into()),
                Duration::ZERO,
            ),
            (StoreError::Conflict, config.io_timeout),
            (
                StoreError::Unavailable("late unknown outcome".into()),
                config.io_timeout,
            ),
        ] {
            let store = LimitedStore::default();
            *store.archive_write_errors.lock().unwrap() = VecDeque::from([
                (fault, elapsed),
                (
                    StoreError::Corrupt("unsafe retry reached the backend".into()),
                    Duration::ZERO,
                ),
            ]);
            let error = restore.apply(&store, &cancel).await.unwrap_err();
            if elapsed.is_zero() {
                assert!(matches!(error, Error::Store(StoreError::Unavailable(_))));
            } else {
                assert!(matches!(error, Error::Timeout));
            }
            assert_eq!(store.archive_write_errors.lock().unwrap().len(), 1);
            assert!(store.load(&scope).await.unwrap().is_none());
        }

        let contended = LimitedStore::default();
        contended
            .archive_write_errors
            .lock()
            .unwrap()
            .extend(std::iter::repeat_with(|| (StoreError::Conflict, Duration::ZERO)).take(1024));
        assert!(matches!(
            restore.apply(&contended, &cancel).await,
            Err(Error::Store(StoreError::Conflict))
        ));
        assert!(contended.load(&scope).await.unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_paces_unavailable_probes_until_grace_expires() {
        let store = Arc::new(LimitedStore {
            probe_errors: Mutex::new(VecDeque::from(vec![
                (
                    StoreError::Unavailable("probe lost its connection".into()),
                    Duration::ZERO,
                );
                4
            ])),
            ..Default::default()
        });
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let runtime = Runtime::new(
            inbox,
            Pipeline::new(Arc::new(Complete)),
            RuntimeConfig {
                poll_interval: Duration::from_secs(60),
                shutdown_grace: Duration::from_millis(600),
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        assert!(!runtime.run(stop).await.unwrap().ready_work_drained);
        // Probes at 0, 250, and 500 ms fail; the next cannot start before grace expires.
        assert_eq!(store.probe_errors.lock().unwrap().len(), 1);
        assert_eq!(store.ready_traversals.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_preserves_definitive_probe_errors_at_the_grace_boundary() {
        for error in [
            StoreError::Corrupt("broken work index".into()),
            StoreError::Invalid("invalid store configuration".into()),
        ] {
            let store = Arc::new(LimitedStore {
                probe_errors: Mutex::new(VecDeque::from([(error.clone(), Duration::from_secs(1))])),
                ..Default::default()
            });
            let inbox = Inbox::new(store, Default::default()).unwrap();
            let runtime = Runtime::new(
                inbox,
                Pipeline::new(Arc::new(Complete)),
                RuntimeConfig {
                    shutdown_grace: Duration::from_secs(1),
                    ..Default::default()
                },
            )
            .unwrap();
            let stop = CancellationToken::new();
            stop.cancel();
            assert_eq!(runtime.run(stop).await.unwrap_err(), error);
        }
    }

    struct LateHandler;

    #[async_trait]
    impl Handler for LateHandler {
        async fn handle(&self, _: &Context) -> Result<(), HandlerError> {
            // Advance the paused clock during the poll that returns success.
            advance_in_this_poll(Duration::from_secs(2)).await;
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn handler_returning_success_after_its_deadline_is_held() {
        let inbox = Inbox::new(Arc::new(MemoryStore::default()), Default::default()).unwrap();
        let event = event(1);
        let scope = event.scope.clone();
        inbox.ingest(event).await.unwrap();
        let runtime = Runtime::new(
            inbox.clone(),
            Pipeline::new(Arc::new(LateHandler)),
            RuntimeConfig {
                handler_timeout: Duration::from_secs(1),
                max_attempts: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        assert!(runtime.run(stop).await.unwrap().ready_work_drained);
        let partition = inbox.inspect(&scope).await.unwrap();
        assert!(partition.receipts.is_empty());
        assert_eq!(
            partition.held_head().unwrap().entry.last_error.as_deref(),
            Some(&*HandlerError::Timeout.to_string())
        );
    }

    struct RetryAt(Deadline);

    #[async_trait]
    impl Handler for RetryAt {
        async fn handle(&self, _: &Context) -> Result<(), HandlerError> {
            tokio::time::advance(Duration::from_millis(400)).await;
            Err(HandlerError::Retry {
                message: "server cooldown".into(),
                schedule: RetrySchedule::At(self.0),
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn runtime_preserves_absolute_retry_deadlines_and_holds_overflow() {
        for overflow in [false, true] {
            let store = Arc::new(MemoryStore::default());
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let mail = event(1);
            let scope = mail.scope.clone();
            inbox.ingest(mail).await.unwrap();
            let due = inbox.clock.deadline_after(Duration::from_secs(2));
            let at = Deadline::from_millis(if overflow { u128::MAX } else { u128::from(due) });
            let runtime = Runtime::new(
                inbox.clone(),
                Pipeline::new(Arc::new(RetryAt(at))),
                RuntimeConfig::default(),
            )
            .unwrap();
            let stop = CancellationToken::new();
            stop.cancel();
            assert!(runtime.run(stop).await.unwrap().ready_work_drained);
            let partition = inbox.inspect(&scope).await.unwrap();
            let control = store.load_control(&scope).await.unwrap().unwrap();
            assert_eq!(control.ready_at_ms(), (!overflow).then_some(due));
            if overflow {
                let head = partition.held_head().unwrap().entry;
                assert!(
                    head.last_error
                        .as_deref()
                        .unwrap()
                        .starts_with("retry deadline cannot be persisted: ")
                );
            } else {
                assert_eq!(partition.queue[0].not_before_ms, due);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn inbox_retry_backoff_does_not_restart_after_a_cas_miss() {
        let store = Arc::new(LimitedStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let mail = event(1);
        let scope = mail.scope.clone();
        inbox.ingest(mail).await.unwrap();
        let ttl = Duration::from_secs(5);
        let claim = inbox.claim(&scope, ttl).await.unwrap().unwrap();
        let gate = Arc::new(ScanGate::default());
        *store.fenced_write_gate.lock().unwrap() = Some(gate.clone());
        let delay = Duration::from_secs(1);
        let due = inbox.clock.deadline_after(delay);
        struct CountedReason(AtomicUsize);
        impl fmt::Display for CountedReason {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fetch_add(1, Ordering::Relaxed);
                for _ in 0..1025 {
                    f.write_str("🚦")?;
                }
                Ok(())
            }
        }
        let reason = CountedReason(AtomicUsize::new(0));
        let failure = inbox.fail_worker(
            &scope,
            claim.fence(),
            &reason,
            Some(RetrySchedule::After(delay)),
        );
        tokio::pin!(failure);
        tokio::select! {
            _ = gate.sampled.notified() => {},
            result = &mut failure => panic!("settlement did not reach its write: {result:?}"),
        }
        tokio::time::advance(Duration::from_millis(400)).await;
        // A render lease changes the control version but not the inbox grant.
        Repository::new(store.inner.clone())
            .claim(&scope, Uuid::new_v4(), ttl)
            .await
            .unwrap();
        gate.resume.notify_one();
        let settlement = failure.await.unwrap();
        assert!(settlement.retry_scheduled);
        assert!(
            matches!(settlement.follow_up, FollowUp::Known(ScopeWork::WakeAt(at)) if at == due)
        );
        let partition = inbox.inspect(&scope).await.unwrap();
        assert_eq!(partition.queue[0].not_before_ms, due);
        assert_eq!(
            partition.queue[0].last_error.as_deref(),
            Some("🚦".repeat(1024).as_str())
        );
        assert_eq!(reason.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            store
                .load_control(&scope)
                .await
                .unwrap()
                .unwrap()
                .ready_at_ms(),
            Some(due)
        );
    }

    async fn full_with_overdue_job(inbox: &Inbox, user: i64) -> Claim {
        let input = event(user);
        let scope = input.scope.clone();
        inbox.ingest(input).await.unwrap();
        let claim = inbox
            .claim(&scope, Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        Scheduler::new(inbox.clone(), Default::default())
            .unwrap()
            .schedule(
                &scope,
                Schedule::once(
                    JobId("overdue".into()),
                    "overdue".into(),
                    serde_json::Value::Null,
                    0,
                ),
            )
            .await
            .unwrap();
        claim
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_scope_promotes_waiting_jobs_without_reporting_a_held_head_as_runnable() {
        use crate::scheduler::Status;

        let inbox = Inbox::new(Arc::new(MemoryStore::default()), Default::default()).unwrap();
        let held = full_with_overdue_job(&inbox, 1).await;
        let other = full_with_overdue_job(&inbox, 2).await;
        let scope = &held.entry.envelope.scope;
        inbox.fail(&held, "hold", None).await.unwrap();

        assert!(matches!(
            inbox.refresh_scope(scope).await.unwrap(),
            ScopeWork::Idle
        ));
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        let job = JobId("overdue".into());
        assert_eq!(
            scheduler.status(scope, &job).await.unwrap(),
            Some(Status::Queued)
        );
        assert_eq!(
            scheduler
                .status(&other.entry.envelope.scope, &job)
                .await
                .unwrap(),
            Some(Status::Scheduled { due_at_ms: 0 }),
        );
        let partition = inbox.inspect(scope).await.unwrap();
        inbox
            .resolve_held(
                scope,
                partition.held_head().unwrap(),
                HeldResolution::Discard,
            )
            .await
            .unwrap();
        assert!(matches!(
            inbox.refresh_scope(scope).await.unwrap(),
            ScopeWork::Ready(_)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_drains_heads_that_become_eligible_behind_the_cursor() {
        for retry in [false, true] {
            let store = Arc::new(LimitedStore {
                gate: ScanGate {
                    continuation_only: true,
                    ..Default::default()
                },
                ..Default::default()
            });
            let inbox = Inbox::new(
                store.clone(),
                InboxConfig {
                    capacity_per_scope: 1,
                    ..Default::default()
                },
            )
            .unwrap();
            let first = full_with_overdue_job(&inbox, 1).await;
            if retry {
                inbox
                    .fail(
                        &first,
                        "retry",
                        Some(RetrySchedule::After(Duration::from_secs(1))),
                    )
                    .await
                    .unwrap();
            }
            for user in 2..=3 {
                let held = full_with_overdue_job(&inbox, user).await;
                inbox.fail(&held, "hold", None).await.unwrap();
            }
            let runtime = Runtime::new(
                inbox.clone(),
                Pipeline::new(Arc::new(Complete)),
                RuntimeConfig {
                    workers: 1,
                    ready_capacity: 2,
                    poll_interval: Duration::from_secs(10),
                    ..Default::default()
                },
            )
            .unwrap();
            let stop = CancellationToken::new();
            stop.cancel();
            store
                .gate
                .arm
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let worker = tokio::spawn(runtime.run(stop));
            // The second and final page is gated after observing the first
            // scope blocked under an index key that will stay at zero.
            store.gate.sampled.notified().await;
            tokio::time::advance(Duration::from_secs(2)).await;
            store.gate.resume.notify_one();

            assert!(worker.await.unwrap().unwrap().ready_work_drained);
            let first = inbox.inspect(&first.entry.envelope.scope).await.unwrap();
            assert!(first.queue.is_empty(), "retry path: {retry}");
            assert_eq!(
                first.receipts.front().unwrap().outcome,
                ReceiptOutcome::Completed
            );
            assert_eq!(first.jobs[&JobId("overdue".into())].phase, Phase::Complete);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_does_not_wait_for_full_held_or_live_leased_scopes() {
        let inbox = Inbox::new(
            Arc::new(MemoryStore::default()),
            InboxConfig {
                capacity_per_scope: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let held = full_with_overdue_job(&inbox, 1).await;
        inbox.fail(&held, "hold", None).await.unwrap();
        let leased = full_with_overdue_job(&inbox, 2).await;
        let scope = &leased.entry.envelope.scope;
        let expiry = inbox
            .inspect(scope)
            .await
            .unwrap()
            .lease
            .unwrap()
            .expires_at_ms;
        let runtime = Runtime::new(
            inbox.clone(),
            Pipeline::new(Arc::new(Complete)),
            RuntimeConfig {
                poll_interval: Duration::from_secs(10),
                ..Default::default()
            },
        )
        .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();

        assert!(runtime.run(stop).await.unwrap().ready_work_drained);
        assert!(inbox.now() < expiry);
        let held = inbox.inspect(&held.entry.envelope.scope).await.unwrap();
        let leased = inbox.inspect(scope).await.unwrap();
        assert_eq!(held.queue[0].status, EntryStatus::Held);
        assert_eq!(leased.lease.unwrap().expires_at_ms, expiry);
        for partition in [held, leased] {
            assert_eq!(
                partition.jobs[&JobId("overdue".into())].phase,
                Phase::Scheduled
            );
        }
    }
}
