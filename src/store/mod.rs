//! Typed scope storage with atomic optimistic concurrency and fenced leases.
//! Backends provide point and batched reads, key scans, and CAS; lease and state semantics are shared.

use std::{
    any::Any,
    borrow::Cow,
    collections::{BTreeMap, HashMap, VecDeque, hash_map},
    future::Future,
    ops::ControlFlow,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    event::Priority,
    inbox::{
        DraftStop, Entry, EventFence, Partition, QueueEntryRef, Receipt, ReceiptLog,
        ReceiptOutcome, ReceiptRetention,
    },
    lifecycle::handoff::{Metadata, check_job_room},
    model::*,
    plan::PlannedAction,
    scheduler::{Job, JobId},
    time::{Clock, before_deadline, sleep_until},
};

#[cfg(feature = "archive")]
pub mod archive;
mod format;
#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
pub(crate) use format::INTERNAL_PAYLOAD_DEPTH;
pub(crate) use format::{
    PayloadSizeError, binary_payload_size, check_broadcast_evidence, check_broadcast_request,
    check_schedule_payload, inbox_event_size, internal_payload_fits, state_payload_size,
    validate_nested_state_data_value, validate_state_data_value,
};

#[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
mod parts;

#[cfg(feature = "redb")]
mod redb;
#[cfg(feature = "redb")]
pub use redb::RedbStore;
#[cfg(feature = "redb")]
pub(crate) use redb::visit_existing_records;
#[cfg(feature = "postgres")]
mod postgres;
#[cfg(feature = "postgres")]
pub use postgres::PostgresStore;
#[cfg(feature = "redis")]
mod redis;
#[cfg(feature = "redis")]
pub use redis::RedisStore;

// Both pool implementations reserve idle-connection slots up front.
#[cfg(any(feature = "postgres", feature = "redis"))]
const MAX_CONNECT_POOL_SIZE: u64 = 4096;
#[cfg(any(feature = "postgres", feature = "redis"))]
const _: () = assert!(MAX_CONNECT_POOL_SIZE <= tokio::sync::Semaphore::MAX_PERMITS as u64);

#[cfg(any(feature = "postgres", feature = "redis"))]
fn validate_pool_capacity(max_connections: u64) -> Result<(), StoreError> {
    if !(1..=MAX_CONNECT_POOL_SIZE).contains(&max_connections) {
        return Err(StoreError::Invalid(format!(
            "connection pool capacity must be 1..={MAX_CONNECT_POOL_SIZE}"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct OperationId(pub Uuid);

impl Default for OperationId {
    fn default() -> Self {
        Self(Uuid::new_v4())
    }
}

impl OperationId {
    /// Stable across retries and process restarts. UUID entropy, not a clock counter.
    pub fn random_id(self) -> i64 {
        nonzero_random_id(self.0.as_bytes()[..8].try_into().expect("UUID length"))
    }

    /// Hash a stable protocol domain, operation UUID, and member identifier.
    pub(crate) fn derive_random_id(self, domain: &[u8], member: &[u8]) -> i64 {
        let mut hash = Sha256::new();
        hash.update(domain);
        hash.update(self.0.as_bytes());
        hash.update(member);
        nonzero_random_id(hash.finalize()[..8].try_into().expect("SHA-256 length"))
    }
}

fn nonzero_random_id(bytes: [u8; 8]) -> i64 {
    let id = i64::from_le_bytes(bytes);
    if id == 0 { 1 } else { id }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeliveryState {
    #[default]
    Ready,
    /// Request may have reached Telegram. Never blindly replay a non-idempotent send.
    InFlight,
    Uncertain,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingOperation {
    pub id: OperationId,
    pub generation: u64,
    pub planned: PlannedAction,
    pub delivery: DeliveryState,
    pub attempts: u32,
    pub last_error: Option<String>,
    /// Absolute retry deadline, preserved across shutdown and recovery.
    pub not_before_ms: crate::rate::Deadline,
}

/// Attempted edits which must settle before an unissued journal tail.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum EditWave {
    #[default]
    Idle,
    Active {
        remaining: usize,
        missing: bool,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct State {
    /// A first inline edit whose previous content is unknown. The operation must
    /// be confirmed before any observed content or subsequent transition exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inline_initialization: Option<OperationId>,
    /// Permanent replay evidence and imported message/key reservations.
    pub adoptions: Vec<crate::adoption::Receipt>,
    pub generation: u64,
    /// Render ownership and conversation generation cursor.
    pub rendering: crate::rendering::Cursor,
    pub desired: Option<Screen>,
    pub observed: Vec<ObservedMessage>,
    pub pending: VecDeque<PendingOperation>,
    pub edit_wave: EditWave,
    pub broadcast: Option<Box<crate::broadcast::Progress>>,
    pub(crate) native_callback: Option<Box<NativeCallbackBinding>>,
    // Quota reads share immutable debt; only a charge needs an owned map.
    pub(crate) outbound_quota: Option<Arc<crate::quota::Ledger>>,
    pub(crate) widget_quota: Option<Arc<crate::widget::quota::Ledger>>,
    pub(crate) campaign_delivery: Option<crate::engine::CampaignDelivery>,
    pub(crate) polling: Option<PollingCheckpoint>,
    pub(crate) shared_cooldown: Option<crate::rate::Deadline>,
    pub(crate) operation: Option<Box<crate::operation::JournalRecord>>,
    pub(crate) join_batch: Option<Box<crate::administration::join_batch::Batch>>,
    pub(crate) guest: Option<Box<crate::guest::journal::Snapshot>>,
    pub(crate) payment_ledger: Option<Box<crate::payment::ledger::Snapshot>>,
    pub(crate) payment_reconciliation: Option<Box<crate::payment::reconcile::StoredEntry>>,
    pub(crate) gift_reconciliation: Option<Box<crate::gift::reconcile::Claim>>,
    pub(crate) inline_catalog: Option<Box<crate::inline::catalog::StoredCatalog>>,
    #[serde(deserialize_with = "crate::codec::deserialize_unique_map")]
    pub(crate) workflows: BTreeMap<String, crate::workflow::Stored>,
    #[serde(deserialize_with = "crate::codec::json_value::deserialize")]
    pub data: BTreeMap<String, serde_json::Value>,
    pub history: Vec<Screen>,
    /// A confirmed external deletion requires a fresh plan before more effects.
    pub needs_reconcile: bool,
    /// Full-width absolute deadline for a journaled flood rejection.
    pub cooldown_until: crate::rate::Deadline,
    pub applied_events: VecDeque<crate::event::EventId>,
}

impl State {
    fn control_projection(&self) -> (u64, crate::rate::Deadline, HandoffReadiness) {
        (
            self.generation,
            self.cooldown_until,
            self.handoff_readiness(),
        )
    }

    fn handoff_readiness(&self) -> HandoffReadiness {
        if self.inline_initialization.is_some()
            || self
                .pending
                .iter()
                .any(|item| item.delivery != DeliveryState::Ready)
        {
            HandoffReadiness::Blocked
        } else if self.needs_reconcile || !self.pending.is_empty() {
            HandoffReadiness::SourceOnly
        } else {
            HandoffReadiness::Ready
        }
    }

    /// Decode a value from application state. The decoded value may borrow
    /// from this state. A missing key is `None`; present JSON null is decoded
    /// as `T`, just like any other present value.
    pub fn get<'a, T: Deserialize<'a>>(&'a self, key: &str) -> Result<Option<T>, DataError> {
        if !valid_data_key(key) {
            return Err(DataError::InvalidKey);
        }
        self.data
            .get(key)
            .map(|value| {
                T::deserialize(value).map_err(|source| DataError::Decode {
                    key: key.into(),
                    source,
                })
            })
            .transpose()
    }
}

// Keep the update body in the inbox, but bind an unacknowledged submission to
// its resolved scope so a takeover cannot admit it in a different partition.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PollingCheckpoint {
    pub(crate) position: Option<PollPosition>,
    pub(crate) committed_at_ms: u64,
    pub(crate) route: Option<PendingPollRoute>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PollPosition {
    pub(crate) offset: i64,
    pub(crate) received_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PendingPollRoute {
    pub(crate) id: i64,
    pub(crate) received_at_ms: u64,
    pub(crate) scope: Scope,
}

#[cfg(feature = "bot-api")]
impl PollingCheckpoint {
    pub(crate) fn validate(&self, bot: BotId) -> Result<(), StoreError> {
        if self.position.is_some_and(|position| {
            position.offset < 2 || position.received_at_ms > self.committed_at_ms
        }) || self.route.as_ref().is_some_and(|route| {
            !(1..i64::MAX).contains(&route.id)
                || route.scope.bot != bot
                || route.scope.validate().is_err()
        }) {
            return Err(StoreError::Corrupt(
                "invalid Bot API polling checkpoint".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeCallbackBinding {
    pub(crate) bot: BotId,
    pub(crate) query: i64,
    pub(crate) peer: Peer,
    pub(crate) id: MessageId,
    pub(crate) digest: [u8; 32],
    pub(crate) scope: Scope,
    pub(crate) source: Option<Target>,
    pub(crate) message: Option<crate::transport::RawResponse>,
}
crate::stars::redacted!(NativeCallbackBinding);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseToken {
    pub owner: Uuid,
    pub fence: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub token: LeaseToken,
    pub expires_at_ms: u64,
}

impl Lease {
    pub(crate) fn matches_fence(self, fence: u64) -> bool {
        fence != 0 && self.token.fence == fence && self.expires_at_ms != 0
    }
}

/// Exclusive cutoff for a compare-and-exchange.
/// Stores check it when applying the mutation, not when the request starts.
#[derive(Debug, Clone, Copy)]
pub struct WriteDeadline {
    expires_at_ms: u64,
    local: Instant,
    expiry: WriteExpiry,
    lease_bound: bool,
}

#[derive(Debug, Clone, Copy)]
enum WriteExpiry {
    Lease,
    Proposal,
}

impl WriteExpiry {
    fn error(self) -> StoreError {
        match self {
            Self::Lease => StoreError::LeaseLost,
            Self::Proposal => StoreError::ProposalExpired,
        }
    }
}

impl WriteDeadline {
    pub fn expires_at_ms(self) -> u64 {
        self.expires_at_ms
    }

    /// Error to return if the backend clock reaches this cutoff. If a
    /// backend-derived lease expires sooner, report `StoreError::LeaseLost`.
    pub fn expiry_error(self) -> StoreError {
        self.expiry.error()
    }

    /// Check a deadline within the caller's process using its monotonic clock.
    pub fn check_local(self) -> Result<(), StoreError> {
        if Instant::now() >= self.local {
            return Err(self.expiry_error());
        }
        Ok(())
    }

    pub(crate) fn from_clock(clock: &Clock, expires_at_ms: u64) -> Result<Self, StoreError> {
        let deadline = Self::for_lease(clock, expires_at_ms)?;
        deadline.check_local()?;
        Ok(deadline)
    }

    fn for_lease(clock: &Clock, expires_at_ms: u64) -> Result<Self, StoreError> {
        let local = clock
            .instant_at_ms(expires_at_ms)
            .ok_or_else(|| StoreError::Invalid("lease expiry exceeds timer range".into()))?;
        Ok(Self {
            expires_at_ms,
            local,
            expiry: WriteExpiry::Lease,
            lease_bound: true,
        })
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn check_completion_snapshot(self, now: Instant) -> Result<(), StoreError> {
        if now >= self.local {
            // A renewal can outlive this snapshot without changing the
            // fence. Re-read control before deciding that authority is lost.
            return Err(StoreError::Conflict);
        }
        Ok(())
    }

    pub(crate) fn proposal(clock: &Clock, local: Instant) -> Self {
        Self {
            // Round down: the backend compares integer epoch milliseconds.
            expires_at_ms: clock.now_at(local),
            local,
            expiry: WriteExpiry::Proposal,
            lease_bound: false,
        }
    }

    pub(crate) fn for_proposal(
        clock: &Clock,
        lease_expires_at_ms: u64,
        cutoff: Option<Instant>,
    ) -> Result<Self, StoreError> {
        if let Some(local) = cutoff {
            let deadline = Self::proposal(clock, local);
            if deadline.expires_at_ms < lease_expires_at_ms {
                deadline.check_local()?;
                return Ok(Self {
                    lease_bound: true,
                    ..deadline
                });
            }
        }
        Self::from_clock(clock, lease_expires_at_ms)
    }
}

/// Render effects that constrain the roles this scope can play in a handoff.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum HandoffReadiness {
    /// No pending render work; can freeze or receive a handoff.
    #[default]
    Ready = 0,
    /// Planned but undispatched work or reconciliation prevents installation.
    SourceOnly = 1,
    /// An in-flight or uncertain effect prevents either transition.
    Blocked = 2,
}

/// Independently readable render, inbox and readiness metadata.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecordControl {
    pub version: u64,
    pub state_revision: u64,
    /// Application render generation at this version; readable without the state body.
    pub generation: u64,
    /// Journaled flood deadline from the same state snapshot.
    pub cooldown_until: crate::rate::Deadline,
    /// Render-side handoff readiness, available without loading the state body.
    pub handoff_readiness: HandoffReadiness,
    pub fence: u64,
    pub lease: Option<Lease>,
    pub frozen: bool,
    /// A frozen source still needs its reserved CAS for confirmation or abort.
    pub handoff_pending: bool,
    pub inbox: InboxControl,
}

impl RecordControl {
    /// Whether a claim needs the body of an active head below the attempt limit.
    pub fn needs_claim_head(&self, now_ms: u64, max_attempts: Option<u32>) -> bool {
        self.inbox.head.is_some_and(|head| {
            head.active && max_attempts.is_none_or(|limit| head.attempts < limit)
        }) && self.head_is_due(now_ms)
    }

    /// Includes inactive heads that must be pruned from a full inbox snapshot.
    pub(crate) fn head_is_due(&self, now_ms: u64) -> bool {
        !self.frozen
            && self.inbox.head_due_at.is_some_and(|at| at <= now_ms)
            && self
                .inbox
                .lease
                .is_none_or(|lease| lease.expires_at_ms <= now_ms)
    }

    fn state_projection(self) -> (u64, crate::rate::Deadline, HandoffReadiness) {
        (self.generation, self.cooldown_until, self.handoff_readiness)
    }

    fn project_state(&mut self, state: &State) {
        (self.generation, self.cooldown_until, self.handoff_readiness) = state.control_projection();
    }

    pub(crate) fn require_handoff_safe(self) -> Result<(), StoreError> {
        if self.handoff_readiness == HandoffReadiness::Blocked {
            return Err(StoreError::Invalid(
                "resolve in-flight or uncertain source effects before handoff".into(),
            ));
        }
        Ok(())
    }

    pub fn ready_at_ms(self) -> Option<u64> {
        if self.frozen {
            None
        } else {
            self.inbox.ready_at_ms()
        }
    }

    fn check_ready_at(self, indexed: Option<u64>) -> Result<(), StoreError> {
        if self.ready_at_ms() != indexed {
            return Err(StoreError::Corrupt(
                "work index deadline differs from record control".into(),
            ));
        }
        Ok(())
    }

    fn has_valid_handoff_shape(self) -> bool {
        (!self.handoff_pending || self.frozen && self.version != u64::MAX)
            && (!self.frozen
                || self.lease.is_none()
                    && self.inbox.lease.is_none()
                    && self.handoff_readiness != HandoffReadiness::Blocked)
    }

    fn has_valid_shape(self) -> bool {
        self.has_valid_handoff_shape()
            && self
                .lease
                .is_none_or(|lease| lease.matches_fence(self.fence))
            && self.inbox.has_valid_shape()
    }

    fn check_handoff_flags(self, handoff: &Metadata) -> Result<(), StoreError> {
        if self.frozen != handoff.is_frozen()
            || self.handoff_pending != handoff.is_pending()
            || !self.has_valid_handoff_shape()
        {
            return Err(StoreError::Corrupt(
                "scope freeze disagrees with handoff metadata or available authority".into(),
            ));
        }
        handoff.validate_frozen_cooldown(self.cooldown_until)
    }

    fn restore_handoff(self, scope: &Scope, handoff: Metadata) -> Result<HandoffRow, StoreError> {
        self.check_handoff_flags(&handoff)?;
        handoff.validate_record(scope, self.state_revision)?;
        Ok(HandoffRow {
            control: self,
            handoff,
        })
    }

    pub(crate) fn matches_handoff_destination(self, revision: Option<u64>) -> bool {
        !self.frozen
            && self.handoff_readiness == HandoffReadiness::Ready
            && revision == Some(self.state_revision)
    }

    pub(crate) fn handoff_destination_loads_bodies(
        self,
        revision: Option<u64>,
        additional_jobs: usize,
        now_ms: u64,
    ) -> bool {
        self.matches_handoff_destination(revision)
            && self.handoff_busy_until(now_ms).is_none()
            && check_job_room(self.inbox, additional_jobs).is_ok()
    }

    pub(crate) fn handoff_busy_until(self, now_ms: u64) -> Option<u64> {
        self.lease
            .into_iter()
            .chain(self.inbox.lease)
            .map(|lease| lease.expires_at_ms)
            .max()
            .filter(|&until| until > now_ms)
    }

    pub(crate) fn require_available(self) -> Result<(), StoreError> {
        if self.frozen {
            Err(StoreError::ScopeHandoff)
        } else {
            Ok(())
        }
    }

    pub(crate) fn grant_inbox(mut self, lease: Lease) -> Result<Self, StoreError> {
        self.require_available()?;
        let invalid = || StoreError::Invalid("invalid inbox lease grant".into());
        let head = self
            .inbox
            .head
            .as_mut()
            .filter(|head| head.active)
            .ok_or_else(invalid)?;
        if self.inbox.head_due_at.is_none()
            || self.inbox.fence.checked_add(1) != Some(lease.token.fence)
            || !lease.matches_fence(lease.token.fence)
        {
            return Err(invalid());
        }
        head.attempts = head
            .attempts
            .checked_add(1)
            .ok_or_else(|| StoreError::Invalid("inbox attempt counter exhausted".into()))?;
        self.version = advance_version(self.version)?;
        self.inbox.fence = lease.token.fence;
        self.inbox.lease = Some(lease);
        Ok(self)
    }

    fn require_lease(self, token: LeaseToken, now_ms: u64) -> Result<Lease, StoreError> {
        self.lease
            .filter(|lease| lease.token == token && lease.expires_at_ms > now_ms)
            .ok_or(StoreError::LeaseLost)
    }

    fn render_update(
        self,
        (token, revision): (LeaseToken, u64),
        fence: Option<crate::inbox::EventFence>,
        release: bool,
        now_ms: u64,
    ) -> Result<(Self, u64), StoreError> {
        self.require_available()?;
        let render = self.require_lease(token, now_ms)?;
        if self.state_revision != revision {
            return Err(StoreError::Conflict);
        }
        let expires = if let Some(fence) = fence {
            self.inbox
                .authorize(fence, now_ms)?
                .expires_at_ms
                .min(render.expires_at_ms)
        } else {
            render.expires_at_ms
        };
        let next = Self {
            version: advance_version(self.version)?,
            state_revision: revision
                .checked_add(1)
                .ok_or_else(|| StoreError::Invalid("state revision overflow".into()))?,
            lease: if release { None } else { self.lease },
            ..self
        };
        Ok((next, expires))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InboxHead {
    pub sequence: u64,
    pub active: bool,
    pub priority: Priority,
    pub attempts: u32,
}

impl InboxHead {
    fn project(entry: QueueEntryRef<'_>, active: bool, attempts: u32) -> (Self, Option<u64>) {
        let due = if active {
            entry.ready.then_some(entry.not_before_ms)
        } else {
            Some(0)
        };
        (
            Self {
                sequence: entry.sequence,
                active,
                priority: entry.event.priority,
                attempts,
            },
            due,
        )
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct InboxControl {
    pub fence: u64,
    pub lease: Option<Lease>,
    pub head: Option<InboxHead>,
    /// Number of jobs in the retained schedule map, in any phase.
    pub job_count: u64,
    /// Number of queued occurrences, including cancelled or replaced revisions.
    pub queued_job_count: u64,
    head_due_at: Option<u64>,
    next_schedule_at: Option<u64>,
}

impl InboxControl {
    fn has_valid_shape(self) -> bool {
        if self.job_count == 0 && self.next_schedule_at.is_some() {
            return false;
        }
        let Some(head) = self.head else {
            return self.lease.is_none()
                && self.head_due_at.is_none()
                && self.queued_job_count == 0;
        };
        head.sequence != u64::MAX
            && (head.active || self.queued_job_count != 0 && self.head_due_at == Some(0))
            && self.lease.is_none_or(|lease| {
                lease.matches_fence(self.fence) && self.head_due_at.is_some() && head.attempts != 0
            })
    }

    fn ready_at_ms(self) -> Option<u64> {
        let until = self.lease.map_or(0, |lease| lease.expires_at_ms);
        self.head_due_at
            .map(|due| due.max(until))
            .into_iter()
            .chain(self.next_schedule_at)
            .min()
    }

    pub(crate) fn next_schedule_at(self) -> Option<u64> {
        self.next_schedule_at
    }

    pub(crate) fn head_due_at(self) -> Option<u64> {
        self.head_due_at
    }

    fn head_attempts(self) -> u32 {
        self.head.map_or(0, |head| head.attempts)
    }

    pub(crate) fn require_lease(
        self,
        fence: crate::inbox::EventFence,
        now_ms: u64,
    ) -> Result<Lease, StoreError> {
        self.lease
            .filter(|lease| lease.token == fence.token && lease.expires_at_ms > now_ms)
            .filter(|_| {
                self.head
                    .is_some_and(|head| head.sequence == fence.sequence)
            })
            .ok_or(StoreError::LeaseLost)
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    fn completion_deadline(
        self,
        fence: EventFence,
        read_started_ms: u64,
        clock: &Clock,
    ) -> Result<(WriteDeadline, u64), StoreError> {
        // Match the read projection's cutoff. Only a lease that was live
        // when the read began can become an ambiguous expiry on this reply.
        let lease = self.require_lease(fence, read_started_ms)?;
        let deadline = WriteDeadline::for_lease(clock, lease.expires_at_ms)?;
        let now = Instant::now();
        deadline.check_completion_snapshot(now)?;
        Ok((deadline, clock.now_at(now)))
    }

    pub(crate) fn refund_attempt(&mut self) -> Result<(), StoreError> {
        let head = self.head.as_mut().ok_or_else(|| {
            StoreError::Corrupt("unstarted claim does not match its inbox head".into())
        })?;
        head.attempts = head
            .attempts
            .checked_sub(1)
            .ok_or_else(|| StoreError::Corrupt("unstarted claim has no recorded attempt".into()))?;
        self.lease = None;
        Ok(())
    }

    pub(crate) fn authorize(
        self,
        fence: crate::inbox::EventFence,
        now_ms: u64,
    ) -> Result<Lease, StoreError> {
        let lease = self.require_lease(fence, now_ms)?;
        if self.head.is_some_and(|head| head.active) {
            Ok(lease)
        } else {
            Err(StoreError::JobCancelled)
        }
    }

    fn project(inbox: InboxView<'_>, next_schedule_at: Option<u64>, queued_job_count: u64) -> Self {
        let (head, head_due_at) = inbox.queue.front().map_or((None, None), |entry| {
            let (head, due) = InboxHead::project(
                entry.into(),
                crate::scheduler::entry_active(inbox.jobs, entry),
                inbox.head_attempts,
            );
            (Some(head), due)
        });
        Self {
            fence: inbox.fence,
            lease: inbox.lease,
            head,
            job_count: inbox.jobs.len() as u64,
            queued_job_count,
            head_due_at,
            next_schedule_at,
        }
    }

    fn validated(scope: &Scope, inbox: InboxView<'_>) -> Result<Self, StoreError> {
        let (next_schedule_at, queued_job_count) = inbox.validate(scope)?;
        Ok(Self::project(inbox, next_schedule_at, queued_job_count))
    }
}

impl From<&crate::inbox::Partition> for InboxControl {
    fn from(inbox: &crate::inbox::Partition) -> Self {
        Self::project(
            InboxView::from(inbox),
            crate::scheduler::next_scheduled_at(&inbox.jobs),
            inbox
                .queue
                .iter()
                .filter(|entry| entry.job.is_some())
                .count() as u64,
        )
    }
}

/// Application state from the exact record version that granted a lease.
/// This is not a guard; the caller must still renew and release the token.
pub struct ClaimedState {
    pub token: LeaseToken,
    /// Application revision for the first fenced save, not the CAS version.
    pub revision: u64,
    pub state: State,
}

/// Store envelope. Backend CAS version is independent of application revision,
/// so heartbeat writes do not invalidate an application's expected revision.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub version: u64,
    pub state_revision: u64,
    pub fence: u64,
    pub lease: Option<Lease>,
    pub state: State,
    /// Independent queue lease/revisions; render saves preserve this field.
    pub inbox: crate::inbox::Partition,
    /// Scope retirement and destination receipts survive render/application saves.
    pub handoff: crate::lifecycle::handoff::Metadata,
}

/// A logical record seen through borrowed payloads and copied lease fields.
#[derive(Clone, Copy)]
#[cfg_attr(feature = "archive", derive(Serialize))]
pub(crate) struct RecordView<'a> {
    pub(crate) version: u64,
    pub(crate) state_revision: u64,
    pub(crate) fence: u64,
    pub(crate) lease: Option<Lease>,
    pub(crate) state: &'a State,
    pub(crate) inbox: InboxView<'a>,
    pub(crate) handoff: &'a Metadata,
}

#[derive(Clone, Copy)]
#[cfg_attr(feature = "archive", derive(Serialize))]
pub(crate) struct InboxView<'a> {
    pub(crate) next_sequence: u64,
    pub(crate) fence: u64,
    pub(crate) lease: Option<Lease>,
    pub(crate) head_attempts: u32,
    pub(crate) queue: &'a VecDeque<Entry>,
    pub(crate) receipts: &'a ReceiptLog,
    pub(crate) jobs: &'a BTreeMap<JobId, Job>,
    pub(crate) draft_stops: &'a VecDeque<DraftStop>,
}

impl<'a> From<&'a Partition> for InboxView<'a> {
    fn from(inbox: &'a Partition) -> Self {
        Self {
            next_sequence: inbox.next_sequence,
            fence: inbox.fence,
            lease: inbox.lease,
            head_attempts: inbox.head_attempts,
            queue: &inbox.queue,
            receipts: &inbox.receipts,
            jobs: &inbox.jobs,
            draft_stops: &inbox.draft_stops,
        }
    }
}

/// Consistent inbox at the observed control revision, without state or handoff bodies.
#[derive(Clone, Default)]
pub struct InboxRow {
    pub control: RecordControl,
    pub inbox: crate::inbox::Partition,
}

/// Claim control and, when executable under the requested policy, the validated FIFO head.
pub struct InboxHeadRow {
    pub control: RecordControl,
    pub entry: Option<Entry>,
}

/// Consistent application state at the exact control revision observed.
#[derive(Clone, Default)]
pub struct StateRow {
    pub control: RecordControl,
    pub state: State,
}

/// Consistent handoff metadata from the same snapshot as its control.
pub struct HandoffRow {
    pub control: RecordControl,
    pub handoff: Metadata,
}

/// Handoff metadata and the optional bodies from the same destination snapshot.
pub struct HandoffDestinationRow {
    pub row: HandoffRow,
    pub bodies: Option<HandoffDestinationBodies>,
}

/// Bodies needed to install at the expected destination revision.
pub struct HandoffDestinationBodies {
    pub state: State,
    pub inbox: Option<Partition>,
}

impl Record {
    pub(crate) fn view(&self) -> RecordView<'_> {
        RecordView {
            version: self.version,
            state_revision: self.state_revision,
            fence: self.fence,
            lease: self.lease,
            state: &self.state,
            inbox: InboxView::from(&self.inbox),
            handoff: &self.handoff,
        }
    }

    pub fn control(&self) -> RecordControl {
        self.control_with_inbox(InboxControl::from(&self.inbox))
    }

    fn validated_control(&self, scope: &Scope) -> Result<RecordControl, StoreError> {
        Ok(self.control_with_inbox(self.view().validate_for_scope(scope)?))
    }

    fn control_with_inbox(&self, inbox: InboxControl) -> RecordControl {
        let mut control = RecordControl {
            version: self.version,
            state_revision: self.state_revision,
            fence: self.fence,
            lease: self.lease,
            frozen: self.handoff.is_frozen(),
            handoff_pending: self.handoff.is_pending(),
            inbox,
            ..RecordControl::default()
        };
        control.project_state(&self.state);
        control
    }

    /// Earliest time to revisit a scope for queue work or schedule maintenance.
    /// Capacity is a runtime policy; the index can nominate a full queue.
    pub fn ready_at_ms(&self) -> Option<u64> {
        self.control().ready_at_ms()
    }
}

#[derive(Clone)]
pub struct Page {
    scopes: Vec<Scope>,
    next: Option<String>,
    bounds: ScanBounds,
}

impl std::fmt::Debug for Page {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Page")
            .field("scopes", &self.scopes)
            .field("next", &self.next)
            .finish()
    }
}

#[derive(Clone)]
struct ScanBounds {
    after: Option<String>,
    limit: usize,
}

impl ScanBounds {
    fn new(after: Option<&str>, limit: usize) -> Self {
        Self {
            after: after.map(str::to_owned),
            limit,
        }
    }
}

impl Page {
    /// Decode and validate up to `limit` scope keys for a [`Store::scan`] implementation.
    ///
    /// Pass the same bounds as the scan that produced `keys`. Keys must be
    /// canonical and strictly increasing in byte order, beginning after `after`.
    /// The accessor must borrow the same key each time for a given row. Only
    /// the first `limit` rows are consumed.
    pub fn from_ordered_keys<K>(
        after: Option<&str>,
        limit: usize,
        keys: impl IntoIterator<Item = Result<K, StoreError>>,
        key_str: impl Fn(&K) -> &str,
    ) -> Result<Self, StoreError> {
        validate_page(limit)?;
        let keys = keys.into_iter().take(limit);
        let mut page = PageBuilder::new(ScanBounds::new(after, limit), keys.size_hint().0, |row| {
            Ok(ScopeKeyRef::Text(key_str(row)))
        });
        for key in keys {
            page.push(key?)?;
        }
        Ok(page.finish())
    }

    pub fn scopes(&self) -> &[Scope] {
        &self.scopes
    }

    /// Split into ordered scopes and an exclusive continuation. A full page
    /// returns the last key, even if a subsequent scan turns up no more rows.
    pub fn into_parts(self) -> (Vec<Scope>, Option<String>) {
        (self.scopes, self.next)
    }

    // Even an empty page must have been produced for exactly these bounds:
    // a later lower bound can silently skip rows before the first result.
    pub(crate) fn validate_request(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(), StoreError> {
        if self.bounds.limit != limit || self.bounds.after.as_deref() != after {
            return Err(StoreError::Corrupt(
                "store returned a page for different scan bounds".into(),
            ));
        }
        Ok(())
    }
}

// Compare stored bytes without revalidating the preceding row's UTF-8.
// Public constructors already receive text, so they skip that validation.
#[derive(Clone, Copy)]
enum ScopeKeyRef<'a> {
    Text(&'a str),
    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis", test))]
    Raw(&'a [u8]),
}

impl<'a> ScopeKeyRef<'a> {
    fn bytes(self) -> &'a [u8] {
        match self {
            Self::Text(key) => key.as_bytes(),
            #[cfg(any(feature = "redb", feature = "postgres", feature = "redis", test))]
            Self::Raw(key) => key,
        }
    }

    fn as_str(self) -> Result<&'a str, StoreError> {
        match self {
            Self::Text(key) => Ok(key),
            #[cfg(any(feature = "redb", feature = "postgres", feature = "redis", test))]
            Self::Raw(key) => std::str::from_utf8(key)
                .map_err(|_| StoreError::Corrupt("stored scope key is not UTF-8".into())),
        }
    }
}

// Hold only the preceding row, not a copy of every raw key. The same builder
// consumes synchronous key iterators and the asynchronous PostgreSQL row stream.
struct PageBuilder<K, F> {
    bounds: ScanBounds,
    scopes: Vec<Scope>,
    last: Option<K>,
    next: Option<String>,
    key: F,
}

impl<K, F> PageBuilder<K, F>
where
    F: Fn(&K) -> Result<ScopeKeyRef<'_>, StoreError>,
{
    fn new(bounds: ScanBounds, capacity: usize, key: F) -> Self {
        Self {
            bounds,
            scopes: Vec::with_capacity(capacity),
            last: None,
            next: None,
            key,
        }
    }

    fn push(&mut self, row: K) -> Result<(), StoreError> {
        if self.scopes.len() == self.bounds.limit {
            return Err(StoreError::Corrupt("store exceeded scan page size".into()));
        }
        let key = (self.key)(&row)?.as_str()?;
        let previous = match &self.last {
            Some(row) => Some((self.key)(row)?.bytes()),
            None => self.bounds.after.as_deref().map(str::as_bytes),
        };
        if previous.is_some_and(|previous| key.as_bytes() <= previous) {
            return Err(StoreError::Corrupt(
                "store scan keys are not strictly increasing after the cursor".into(),
            ));
        }
        self.scopes.push(decode_scope_key(key)?);
        if self.scopes.len() == self.bounds.limit {
            self.next = Some(key.to_owned());
            self.last = None;
        } else {
            self.last = Some(row);
        }
        Ok(())
    }

    fn finish(self) -> Page {
        Page {
            scopes: self.scopes,
            next: self.next,
            bounds: self.bounds,
        }
    }
}

/// Work-index lower bound. Deadline ties use canonical scope key bytes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReadyCursor {
    pub at_ms: u64,
    // None sorts before every key at the deadline, even a malformed empty
    // key. Exact-key bounds share their bytes across continuations and pages.
    scope_key: Option<Arc<str>>,
}

impl ReadyCursor {
    /// Include every row at `at_ms` and later.
    pub const fn from_deadline(at_ms: u64) -> Self {
        Self {
            at_ms,
            scope_key: None,
        }
    }

    /// Resume strictly after `(at_ms, scope_key)`. The key is an opaque bound
    /// and need not identify a stored scope.
    pub fn after_key(at_ms: u64, scope_key: impl Into<Arc<str>>) -> Self {
        Self {
            at_ms,
            scope_key: Some(scope_key.into()),
        }
    }

    /// The exclusive key component, or `None` for an inclusive deadline.
    pub fn scope_key(&self) -> Option<&str> {
        self.scope_key.as_deref()
    }
}

#[cfg(any(feature = "redb", feature = "redis"))]
const DEADLINE_BYTES: usize = size_of::<u64>();

// Big-endian deadlines sort bytewise before the canonical scope tie-breaker.
#[cfg(any(feature = "redb", feature = "redis"))]
fn split_ready_member(member: &[u8]) -> Option<(u64, &[u8])> {
    let (deadline, scope) = member.split_first_chunk::<DEADLINE_BYTES>()?;
    Some((u64::from_be_bytes(*deadline), scope))
}

#[cfg(any(feature = "postgres", feature = "redis"))]
fn first_ready_row_only(after: Option<&ReadyCursor>, now_ms: u64, limit: usize) -> bool {
    // The first row suffices for a one-row page. If the cursor is already
    // beyond the cutoff, only the first future deadline can be returned.
    limit == 1 || after.is_some_and(|cursor| cursor.at_ms > now_ms)
}

pub struct ReadyPage {
    rows: Vec<(Scope, InboxControl)>,
    next: Option<ReadyCursor>,
    next_due_ms: Option<u64>,
    after: Option<ReadyCursor>,
    now_ms: u64,
    limit: usize,
}

impl ReadyPage {
    /// Decode a bounded ordered index range. Each row must carry the scope
    /// control from the same snapshot as the index key. The first future
    /// row supplies a wakeup deadline, not a candidate or a cursor.
    pub fn from_ordered_rows<K>(
        after: Option<&ReadyCursor>,
        now_ms: u64,
        limit: usize,
        rows: impl IntoIterator<Item = Result<K, StoreError>>,
        key: impl Fn(&K) -> Result<(u64, &str), StoreError>,
        control: impl Fn(&K) -> Result<RecordControl, StoreError>,
    ) -> Result<Self, StoreError> {
        let mut page = ReadyPageBuilder::new(after.cloned(), now_ms, limit, |row: &K| {
            let (at_ms, key) = key(row)?;
            Ok((at_ms, ScopeKeyRef::Text(key)))
        })?;
        for row in rows {
            page.push(row?, |row, at_ms, _| {
                let control = control(row)?;
                if !control.has_valid_shape() {
                    return Err(StoreError::Corrupt("invalid work index control".into()));
                }
                control.check_ready_at(Some(at_ms))?;
                Ok(control.inbox)
            })?;
        }
        Ok(page.finish())
    }

    pub fn into_parts(self) -> (Vec<Scope>, Option<ReadyCursor>) {
        (
            self.rows.into_iter().map(|(scope, _)| scope).collect(),
            self.next,
        )
    }

    pub(crate) fn into_rows(self) -> (Vec<(Scope, InboxControl)>, Option<ReadyCursor>) {
        (self.rows, self.next)
    }

    /// The first future deadline when the due page did not fill.
    pub fn next_due_ms(&self) -> Option<u64> {
        self.next_due_ms
    }

    pub(crate) fn validate_request(
        &self,
        after: Option<&ReadyCursor>,
        now_ms: u64,
        limit: usize,
    ) -> Result<(), StoreError> {
        if self.after.as_ref() != after || self.now_ms != now_ms || self.limit != limit {
            return Err(StoreError::Corrupt(
                "store returned different work index bounds".into(),
            ));
        }
        Ok(())
    }
}

struct ReadyPageBuilder<K, F> {
    after: Option<ReadyCursor>,
    now_ms: u64,
    limit: usize,
    rows: Vec<(Scope, InboxControl)>,
    last: Option<(u64, K)>,
    next: Option<ReadyCursor>,
    next_due_ms: Option<u64>,
    key: F,
}

impl<K, F> ReadyPageBuilder<K, F>
where
    F: Fn(&K) -> Result<(u64, ScopeKeyRef<'_>), StoreError>,
{
    fn new(
        after: Option<ReadyCursor>,
        now_ms: u64,
        limit: usize,
        key: F,
    ) -> Result<Self, StoreError> {
        validate_page(limit)?;
        Ok(Self {
            after,
            now_ms,
            limit,
            rows: Vec::new(),
            last: None,
            next: None,
            next_due_ms: None,
            key,
        })
    }

    fn push(
        &mut self,
        row: K,
        check: impl FnOnce(&K, u64, &str) -> Result<InboxControl, StoreError>,
    ) -> Result<(), StoreError> {
        if self.rows.len() == self.limit || self.next_due_ms.is_some() {
            return Err(StoreError::Corrupt(
                "store exceeded work index page bounds".into(),
            ));
        }
        let (at_ms, key) = (self.key)(&row)?;
        let key = key.as_str()?;
        let out_of_order = if let Some((previous_at, previous)) = &self.last {
            *previous_at > at_ms
                || (*previous_at == at_ms && (self.key)(previous)?.1.bytes() >= key.as_bytes())
        } else {
            self.after.as_ref().is_some_and(|after| {
                (after.at_ms, after.scope_key().map(str::as_bytes)) >= (at_ms, Some(key.as_bytes()))
            })
        };
        if out_of_order {
            return Err(StoreError::Corrupt("invalid work index page order".into()));
        }
        let inbox = check(&row, at_ms, key)?;
        if at_ms > self.now_ms {
            validate_stored_scope_key(key)?;
            self.next_due_ms = Some(at_ms);
        } else {
            self.rows.push((decode_scope_key(key)?, inbox));
            if self.rows.len() == self.limit {
                self.next = Some(ReadyCursor::after_key(at_ms, key));
                self.last = None;
            } else {
                self.last = Some((at_ms, row));
            }
        }
        Ok(())
    }

    fn finish(self) -> ReadyPage {
        ReadyPage {
            rows: self.rows,
            next: self.next,
            next_due_ms: self.next_due_ms,
            after: self.after,
            now_ms: self.now_ms,
            limit: self.limit,
        }
    }
}

fn decode_scope_key(key: &str) -> Result<Scope, StoreError> {
    Scope::from_storage_key(key).ok_or_else(scope_key_error)
}

fn validate_stored_scope_key(key: &str) -> Result<(), StoreError> {
    Scope::validate_storage_key(key).ok_or_else(scope_key_error)
}

fn scope_key_error() -> StoreError {
    StoreError::Corrupt("invalid stored scope key".into())
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum StoreError {
    #[error("storage unavailable: {0}")]
    Unavailable(String),
    #[error("corrupt stored record: {0}")]
    Corrupt(String),
    #[error("state revision conflict")]
    Conflict,
    #[error("interaction is owned by another worker until {until_ms}")]
    Busy { until_ms: u64 },
    #[error("worker lease expired or was superseded")]
    LeaseLost,
    #[error("render proposal expired before commit")]
    ProposalExpired,
    #[error("invalid storage operation: {0}")]
    Invalid(String),
    #[error("event exceeds the {limit}-byte inbox size limit")]
    InboxEventTooLarge { limit: usize },
    #[error("durable scope capacity exhausted; apply backpressure or archive completed work")]
    Capacity,
    #[error("encoded scope record exceeds the backend size limit")]
    RecordCapacity,
    #[error("record batch exceeds the backend size limit")]
    BatchCapacity,
    #[error("runtime ingress is closed")]
    Closed,
    #[error("job was cancelled or replaced")]
    JobCancelled,
    #[error("message generation was stopped by its recipient")]
    GenerationStopped,
    #[error("scope is frozen by a chat migration handoff")]
    ScopeHandoff,
}

impl StoreError {
    /// Stable, bounded label for logs and metrics. Unlike Display/Debug, this
    /// never includes backend messages, credentials, paths or application data.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Unavailable(_) => "unavailable",
            Self::Corrupt(_) => "corrupt",
            Self::Conflict => "conflict",
            Self::Busy { .. } => "busy",
            Self::LeaseLost => "lease_lost",
            Self::ProposalExpired => "proposal_expired",
            Self::Invalid(_) => "invalid",
            Self::InboxEventTooLarge { .. } => "inbox_event_too_large",
            Self::Capacity => "capacity",
            Self::RecordCapacity => "record_capacity",
            Self::BatchCapacity => "batch_capacity",
            Self::Closed => "closed",
            Self::JobCancelled => "job_cancelled",
            Self::GenerationStopped => "generation_stopped",
            Self::ScopeHandoff => "scope_handoff",
        }
    }
}

/// One absolute cutoff for a storage operation and its retries.
#[derive(Clone, Copy)]
pub struct StorageBudget {
    cutoff: Instant,
    elapsed: BudgetElapsed,
}

#[derive(Clone, Copy)]
enum BudgetElapsed {
    Unavailable(&'static str),
    LeaseLost,
}

impl StorageBudget {
    /// Start a budget that returns an unavailable error with `timeout_reason`.
    pub fn new(timeout: Duration, timeout_reason: &'static str) -> Result<Self, StoreError> {
        let cutoff = Instant::now().checked_add(timeout).ok_or_else(|| {
            StoreError::Invalid("journal storage deadline is out of range".into())
        })?;
        Ok(Self::until(cutoff, timeout_reason))
    }

    pub(crate) fn until(cutoff: Instant, timeout_reason: &'static str) -> Self {
        Self {
            cutoff,
            elapsed: BudgetElapsed::Unavailable(timeout_reason),
        }
    }

    /// The cutoff in Tokio's monotonic clock.
    pub fn cutoff(self) -> Instant {
        self.cutoff
    }

    pub(crate) fn limit(self, outer: Option<Self>) -> Self {
        outer
            .filter(|outer| outer.cutoff < self.cutoff)
            .unwrap_or(self)
    }

    fn timeout(self) -> StoreError {
        match self.elapsed {
            BudgetElapsed::Unavailable(reason) => StoreError::Unavailable(reason.into()),
            BudgetElapsed::LeaseLost => StoreError::LeaseLost,
        }
    }

    /// Stop work when the operation's cutoff has been reached.
    pub fn check(self) -> Result<(), StoreError> {
        if Instant::now() >= self.cutoff {
            return Err(self.timeout());
        }
        Ok(())
    }

    /// Keep a definitive acknowledgement for cleanup even if the poll
    /// returning it exhausted the deadline. Check again before using it.
    pub(crate) async fn acknowledge<T, E>(
        self,
        work: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E>
    where
        E: From<StoreError>,
    {
        before_deadline(self.cutoff, work)
            .await
            .ok_or_else(|| self.timeout())?
    }

    pub(crate) async fn wait<T, E>(self, work: impl Future<Output = Result<T, E>>) -> Result<T, E>
    where
        E: From<StoreError>,
    {
        let value = self.acknowledge(work).await?;
        // A CAS can have committed even when its acknowledgement arrived late.
        self.check()?;
        Ok(value)
    }

    /// Stop a read on cancellation, including a cancellation observed in the
    /// poll that returns a successful result. Preserve definite read errors.
    pub(crate) async fn read_cancellable<T, E>(
        self,
        work: impl Future<Output = Result<T, StoreError>>,
        cancel: &CancellationToken,
        cancelled: impl Fn() -> E,
    ) -> Result<T, E>
    where
        E: From<StoreError>,
    {
        let value = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(cancelled()),
            result = self.wait(work) => result?,
        };
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        Ok(value)
    }

    pub(crate) async fn run<T, E, F>(
        timeout: Duration,
        timeout_reason: &'static str,
        work: impl FnOnce(Self) -> F,
    ) -> Result<T, E>
    where
        E: From<StoreError>,
        F: Future<Output = Result<T, E>>,
    {
        let budget = Self::new(timeout, timeout_reason)?;
        budget.wait(work(budget)).await
    }
}

/// A single application read and its opaque backend CAS evidence.
pub struct ScopeSnapshot {
    scope: Scope,
    backend: Arc<dyn Store>,
    record: RecordProposal,
    existed: bool,
}

impl ScopeSnapshot {
    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    pub fn revision(&self) -> u64 {
        self.view().state_revision
    }

    pub fn state(&self) -> &State {
        self.view().state
    }

    pub(crate) fn view(&self) -> RecordView<'_> {
        self.record.view()
    }

    pub fn into_state(self) -> State {
        self.record.into_state()
    }

    /// Read scheduler provenance from the captured inbox claim. Commit still
    /// needs to authorize the lease and occurrence against the current record.
    pub(crate) fn claimed_job(
        &self,
        fence: crate::inbox::EventFence,
    ) -> Option<&crate::scheduler::JobRef> {
        let inbox = self.view().inbox;
        if inbox.lease?.token != fence.token {
            return None;
        }
        let entry = inbox
            .queue
            .front()
            .filter(|entry| entry.sequence == fence.sequence)?;
        entry.job.as_ref()
    }

    /// Decode application data, optionally borrowing from this snapshot.
    /// See [`State::get`] for missing keys and JSON null.
    pub fn get<'a, T: Deserialize<'a>>(&'a self, key: &str) -> Result<Option<T>, DataError> {
        self.state().get(key)
    }
}

pub(crate) struct ClaimSnapshot {
    existed: bool,
    record: RecordProposal,
    pub(crate) replay_only: bool,
}

#[derive(Debug, Error)]
pub enum DataError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("application data keys must be 1–128 bytes")]
    InvalidKey,
    #[error("cannot decode application data at {key:?}: {source}")]
    Decode {
        key: String,
        source: serde_json::Error,
    },
    #[error("cannot encode application data at {key:?}: {source}")]
    Encode {
        key: String,
        source: serde_json::Error,
    },
}

pub(crate) fn valid_data_key(key: &str) -> bool {
    (1..=128).contains(&key.len())
}

/// Maximum number of record bodies requested by one [`Store::load_batch`] call.
pub const MAX_LOAD_BATCH: usize = 16;

/// A conditional record read. An unchanged version does not read the payload.
#[allow(clippy::large_enum_variant)]
pub enum RecordUpdate<T = Record> {
    Unchanged,
    Changed(Option<T>),
}

/// Atomic compare-and-exchange is required, including across processes for
/// persistent implementations. An outage must return Err, never Ok(None).
/// Queued events and scope-bearing handoff metadata must match the record's key.
/// Treat a mismatch as corruption, not an absent record.
/// A matched write checks its time bounds while holding write authority, after
/// waiting for any lock. Use the backend's clock, not the time of the caller's
/// read. A standalone proposal deadline only narrows the write window.
/// Report its [`WriteDeadline::expiry_error`] if that deadline is the limiting
/// bound. Checks use epoch milliseconds; keep distributed clocks synchronized.
/// An expired lease cannot be renewed and an expired grant cannot be
/// inserted or installed ([`StoreError::LeaseLost`]). A takeover or a payload
/// write that removes a lease without a lease-bound deadline must wait for its
/// expiry ([`StoreError::Busy`]).
/// Lease-only cleanup may release the exact owner without touching payload.
///
/// A locally oversized proposal is not a capacity failure if the expected
/// record does not match: return `false` so the caller can replan. Check
/// observed corruption before returning [`StoreError::RecordCapacity`].
///
/// On a CAS, [`StoreError::Conflict`] means a confirmed abort. Report a
/// transport failure with an unknown write outcome as [`StoreError::Unavailable`],
/// never as contention.
#[async_trait]
pub trait Store: Send + Sync + Any {
    async fn load(&self, scope: &Scope) -> Result<Option<Record>, StoreError>;
    /// Compare the cached CAS version (`None` means the scope was absent).
    /// On a mismatch, return the full record from the snapshot that observed
    /// the mismatch. Like `load_control`, an unchanged read validates the
    /// control but does not read or validate the payloads.
    async fn load_if_changed(
        &self,
        scope: &Scope,
        known: Option<u64>,
    ) -> Result<RecordUpdate, StoreError>;

    /// Read `1..=MAX_LOAD_BATCH` scopes in one backend batch, without a separate
    /// request per scope. Return one slot per input in input order, including
    /// repeated scopes. Only a genuinely absent record is `None`; invalid
    /// scopes, inconsistent or corrupt records, and read failures return `Err`.
    /// If the request or complete reply cannot fit, return [`StoreError::BatchCapacity`].
    /// A reply-limit rejection checks control and work-index metadata from
    /// the same snapshot, but does not validate unread record bodies.
    async fn load_batch(&self, scopes: &[Scope]) -> Result<Vec<Option<Record>>, StoreError>;
    /// Read the render lease without fetching the scope's payloads.
    async fn load_control(&self, scope: &Scope) -> Result<Option<RecordControl>, StoreError>;

    /// Acquire, extend or release an existing scope's lease without rewriting
    /// durable payloads. An inbox grant increments the head's attempt count and
    /// fence by one and publishes the new readiness in the same operation.
    /// A grant must come from the validated inbox head at the expected revision.
    /// Releasing an unstarted grant can refund exactly one attempt on that
    /// same head without changing the fence. It requires live owner authority
    /// or expiration of the prior lease at the storage clock.
    /// Return `false` for a definite miss of the complete expected control.
    async fn compare_exchange_lease(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: RecordControl,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError>;

    /// Read application/render state, independent of the queue and handoff bodies.
    async fn load_state(&self, scope: &Scope) -> Result<Option<StateRow>, StoreError>;

    /// Read state for `1..=MAX_LOAD_BATCH` scopes from one snapshot, without
    /// loading queue or handoff bodies. Order, duplicates, absence, and
    /// batch-capacity errors follow [`Store::load_batch`]. A singleton can
    /// read the state of any legal record on this backend.
    async fn load_states(&self, scopes: &[Scope]) -> Result<Vec<Option<StateRow>>, StoreError>;

    /// Replace an existing scope's state, leaving its handoff intact. With
    /// `inbox`, atomically replace the queue and readiness in the same CAS;
    /// otherwise leave both unchanged. `next.control.inbox` must equal the
    /// expected inbox control; derive any replacement from `inbox` itself.
    /// The persisted render generation is derived from `next.state`.
    async fn compare_exchange_state(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: &StateRow,
        inbox: Option<&Partition>,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError>;

    /// Read a batch from one queue snapshot without fetching state or handoff bodies.
    /// A multi-scope request or reply may exceed the backend's batch limit.
    /// A singleton can read the inbox of any legal record on that backend.
    /// Reply-limit rejections check metadata as in [`Store::load_batch`].
    async fn load_inboxes(&self, scopes: &[Scope]) -> Result<Vec<Option<InboxRow>>, StoreError>;

    /// Verify the control and ready index, returning `None` only if the scope is absent.
    /// Read the queue shape and head (but not follower bodies) from the same snapshot
    /// only when [`RecordControl::needs_claim_head`] is true for the given cutoff
    /// and attempt limit. Pruning or holding a head requires a full inbox read.
    /// Use `budget` for both I/O and decoding work, including backend retries.
    async fn load_inbox_head(
        &self,
        scope: &Scope,
        now_ms: u64,
        max_attempts: Option<u32>,
        budget: StorageBudget,
    ) -> Result<Option<InboxHeadRow>, StoreError>;

    /// Read control and handoff metadata from one snapshot, and verify its work
    /// index. Do not fetch or decode the state or inbox bodies.
    async fn load_handoff(&self, scope: &Scope) -> Result<Option<HandoffRow>, StoreError>;

    /// Verify the destination's control, handoff metadata, and work index in
    /// one snapshot. Fetch state only for an active row at the requested
    /// revision with no pending render work, no lease live at `now_ms`, and
    /// room for `additional_jobs`. Fetch its inbox only for a nonzero count.
    /// `None` expects an absent destination and never fetches bodies; an
    /// existing row still returns its metadata even if it cannot accept jobs.
    async fn load_handoff_destination(
        &self,
        scope: &Scope,
        revision: Option<u64>,
        additional_jobs: usize,
        now_ms: u64,
    ) -> Result<Option<HandoffDestinationRow>, StoreError>;

    /// Install into an existing active destination with the exact observed
    /// handoff snapshot. Append one receipt at the next state revision,
    /// atomically replacing state and optionally the inbox. Advance both
    /// fences, clear expired leases, and update readiness.
    async fn compare_exchange_handoff_install(
        &self,
        scope: &Scope,
        expected: &HandoffRow,
        state: State,
        inbox: Option<Partition>,
        handoff: Metadata,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError>;

    /// Apply a single transition to the exact observed handoff snapshot.
    /// Atomically update readiness without replacing state or inbox bodies.
    /// Freeze advances both fences and the state revision; confirmation keeps
    /// the revision; abort advances it and restores inbox eligibility.
    /// Return the exact committed control, or `None` on a definite miss.
    async fn compare_exchange_handoff(
        &self,
        scope: &Scope,
        expected: &HandoffRow,
        handoff: Metadata,
        deadline: Option<WriteDeadline>,
    ) -> Result<Option<RecordControl>, StoreError>;

    /// Verify the named completed handoff and return it with the inbox from
    /// the same snapshot, without reading application state. A missing scope
    /// or a handoff that is not the named completed handoff returns `Conflict`
    /// before decoding the queue body.
    async fn load_retired_inbox(
        &self,
        scope: &Scope,
        handoff: OperationId,
    ) -> Result<(InboxRow, crate::lifecycle::handoff::Receipt), StoreError>;

    /// Replace only an existing scope's inbox and work index; retain state and
    /// handoff. Compare the complete expected control, derive readiness from
    /// the replacement, and advance the CAS version by one. Return
    /// [`StoreError::RecordCapacity`] for a definite no-write size rejection.
    /// Holding an existing head without its lease must respect its stored retry deadline.
    async fn compare_exchange_inbox(
        &self,
        scope: &Scope,
        expected: RecordControl,
        inbox: &Partition,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError>;

    /// Insert a complete scope with `None`, without overwriting an existing one.
    /// For an existing scope, replace its state and inbox only if the control
    /// still matches, the scope is active, and the supplied handoff is unchanged.
    async fn compare_exchange(
        &self,
        scope: &Scope,
        expected: Option<RecordControl>,
        next: &Record,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError>;
    /// Scan encoded scope keys in ascending byte order, strictly after an
    /// optional opaque cursor. Page size must be in 1..=1024. See
    /// [`Page::from_ordered_keys`] for scope validation and the continuation convention.
    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Page, StoreError>;

    /// Read the transactionally maintained work index, not all stored scopes.
    /// Return up to `limit` due rows, with the first future deadline within
    /// the requested range when the page did not fill. See
    /// [`ReadyPage::from_ordered_rows`] and [`ReadyCursor`].
    async fn scan_ready(
        &self,
        after: Option<&ReadyCursor>,
        now_ms: u64,
        limit: usize,
    ) -> Result<ReadyPage, StoreError>;
}

/// A state-only transaction creates a scope with an empty queue and handoff.
/// On success, `next` contains the acknowledged control and state.
pub(crate) async fn write_state(
    store: &dyn Store,
    scope: &Scope,
    expected: Option<RecordControl>,
    next: &mut StateRow,
    deadline: Option<WriteDeadline>,
) -> Result<bool, StoreError> {
    let written = if let Some(expected) = expected {
        store
            .compare_exchange_state(scope, expected, next, None, deadline)
            .await
    } else {
        let control = next.control;
        if control.frozen || control.handoff_pending || control.inbox != InboxControl::default() {
            return Err(StoreError::Invalid(
                "cannot create a scope with nonempty inbox or handoff control from a state write"
                    .into(),
            ));
        }
        let record = Record {
            version: control.version,
            state_revision: control.state_revision,
            fence: control.fence,
            lease: control.lease,
            state: std::mem::take(&mut next.state),
            ..Record::default()
        };
        let written = store.compare_exchange(scope, None, &record, deadline).await;
        next.state = record.state;
        written
    }?;
    if written {
        next.control.project_state(&next.state);
    }
    Ok(written)
}

fn validate_scope(scope: &Scope) -> Result<(), StoreError> {
    scope
        .validate()
        .map_err(|e| StoreError::Invalid(e.to_string()))
}

pub(crate) fn key(scope: &Scope) -> Result<String, StoreError> {
    validate_scope(scope)?;
    Ok(scope.storage_key())
}

#[cfg(any(feature = "redb", feature = "redis", feature = "postgres"))]
pub(super) fn key_with_limit(scope: &Scope, max_bytes: usize) -> Result<String, StoreError> {
    let len = validated_key_len(scope, max_bytes)?;
    Ok(scope.storage_key_with_capacity(len))
}

#[cfg(any(feature = "redb", feature = "redis", feature = "postgres"))]
fn validated_key_len(scope: &Scope, max_bytes: usize) -> Result<usize, StoreError> {
    validate_scope(scope)?;
    scope.storage_key_len_within(max_bytes).ok_or_else(|| {
        StoreError::Invalid(format!(
            "scope key exceeds the {max_bytes}-byte storage limit"
        ))
    })
}

#[cfg(any(feature = "redb", feature = "redis", feature = "postgres"))]
fn validate_scan_cursor(after: Option<&str>, max_bytes: usize) -> Result<(), StoreError> {
    // Cursors are opaque exclusive bounds. Only constrain their size; do not
    // decode them or require the corresponding scope to exist.
    if after.is_some_and(|key| key.len() > max_bytes) {
        return Err(StoreError::Invalid(format!(
            "scan cursor exceeds the {max_bytes}-byte scope key limit"
        )));
    }
    Ok(())
}

/// A correlation label for diagnostics, never a storage key or authorization token.
pub(crate) fn scope_fingerprint(scope: &Scope) -> Option<String> {
    let fingerprint = key_fingerprint(&key(scope).ok()?);
    Some(crate::codec::prefixed_hex("", &fingerprint))
}

pub(crate) fn key_fingerprint(key: &str) -> [u8; 8] {
    Sha256::digest(key.as_bytes())[..8]
        .try_into()
        .expect("SHA-256 has at least eight bytes")
}

fn validate_cas(expected: Option<RecordControl>, next: RecordControl) -> Result<(), StoreError> {
    if !next.has_valid_shape() {
        return Err(StoreError::Invalid(
            "invalid proposed record control".into(),
        ));
    }
    let wanted = if let Some(expected) = expected {
        validate_expected_control(expected)?;
        if expected.frozen || next.frozen {
            return Err(StoreError::ScopeHandoff);
        }
        if next.state_revision < expected.state_revision
            || !valid_lease_transition(expected.fence, expected.lease, next.fence, next.lease)
        {
            return Err(StoreError::Invalid(
                "a full write cannot regress revisions or lease authority".into(),
            ));
        }
        validate_inbox_lease_transition(expected.inbox, next.inbox)?;
        advance_version(expected.version)?
    } else {
        if next.inbox.lease.is_some() {
            validate_inbox_lease_transition(InboxControl::default(), next.inbox)?;
        }
        0
    };
    if next.version != wanted {
        return Err(StoreError::Invalid(
            "CAS must advance version by one".into(),
        ));
    }
    Ok(())
}

fn handoff_replacement_error() -> StoreError {
    StoreError::Invalid("whole-record updates cannot replace handoff metadata".into())
}

fn handoff_snapshot_error() -> StoreError {
    StoreError::Corrupt("handoff metadata does not match the observed snapshot".into())
}

fn valid_lease_transition(
    old_fence: u64,
    old: Option<Lease>,
    new_fence: u64,
    new: Option<Lease>,
) -> bool {
    new_fence >= old_fence
        && new.is_none_or(|new| match old {
            Some(old) if old.token == new.token => new.expires_at_ms >= old.expires_at_ms,
            _ => new_fence > old_fence,
        })
}

fn validate_inbox_lease_transition(old: InboxControl, new: InboxControl) -> Result<(), StoreError> {
    let mut valid = valid_lease_transition(old.fence, old.lease, new.fence, new.lease);
    if let Some(lease) = new.lease {
        if let Some(prior) = old.lease.filter(|prior| prior.token == lease.token) {
            // A cancelled job may retain its lease for cleanup, but a claim
            // cannot move to a different event or extend an inactive head.
            valid &= new.head.map(|head| head.sequence) == old.head.map(|head| head.sequence)
                && (lease == prior || new.head.is_some_and(|head| head.active));
        } else {
            valid &= new.head.is_some_and(|head| head.active);
        }
    }
    if !valid {
        return Err(StoreError::Invalid("invalid inbox lease transition".into()));
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LeaseMutation {
    Render,
    Inbox,
}

fn valid_extension(old: Option<Lease>, next: Option<Lease>) -> bool {
    old.is_some_and(|old| {
        next.is_none_or(|next| next.token == old.token && next.expires_at_ms > old.expires_at_ms)
    })
}

#[derive(Clone, Copy, Default)]
struct WriteGuards {
    expiry: Option<(u64, WriteExpiry)>,
    not_before_ms: Option<u64>,
}

enum Release {
    Cleanup,
    Owner,
    AfterExpiry,
}

impl Release {
    fn payload(same_fence: bool, deadline: Option<WriteDeadline>) -> Self {
        if same_fence && deadline.is_some_and(|deadline| deadline.lease_bound) {
            Self::Owner
        } else {
            Self::AfterExpiry
        }
    }
}

impl WriteGuards {
    fn from_deadline(deadline: Option<WriteDeadline>) -> Self {
        Self {
            expiry: deadline.map(|deadline| (deadline.expires_at_ms, deadline.expiry)),
            not_before_ms: None,
        }
    }

    fn for_lease(
        mutation: LeaseMutation,
        expected: RecordControl,
        next: RecordControl,
        deadline: Option<WriteDeadline>,
    ) -> Self {
        if mutation == LeaseMutation::Inbox && next.inbox.head != expected.inbox.head {
            return Self::for_inbox(expected.inbox, next.inbox, deadline);
        }
        let mut guards = Self::from_deadline(deadline);
        let release = if deadline.is_some_and(|deadline| deadline.lease_bound) {
            Release::Owner
        } else {
            Release::Cleanup
        };
        let (old, new) = match mutation {
            LeaseMutation::Render => (expected.lease, next.lease),
            LeaseMutation::Inbox => (expected.inbox.lease, next.inbox.lease),
        };
        guards.transition(old, new, release);
        guards
    }

    fn for_state(
        expected: RecordControl,
        next: RecordControl,
        deadline: Option<WriteDeadline>,
    ) -> Self {
        let mut guards = Self::for_inbox(expected.inbox, next.inbox, deadline);
        guards.transition(expected.lease, next.lease, Release::payload(true, deadline));
        guards
    }

    fn for_inbox(
        expected: InboxControl,
        next: InboxControl,
        deadline: Option<WriteDeadline>,
    ) -> Self {
        let mut guards = Self::from_deadline(deadline);
        guards.transition(
            expected.lease,
            next.lease,
            Release::payload(expected.fence == next.fence, deadline),
        );
        if next
            .lease
            .is_some_and(|lease| expected.lease.is_none_or(|old| old.token != lease.token))
        {
            guards.not_before_ms = guards.not_before_ms.max(next.head_due_at);
        } else if let Some(due) = expected.head_due_at
            && next.head_due_at.is_none()
            && next
                .head
                .zip(expected.head)
                .is_some_and(|(next, old)| next.sequence == old.sequence)
            && deadline.is_none_or(|deadline| !deadline.lease_bound)
        {
            // Holding the same head without its lease is subject to its
            // retry deadline, just like granting a replacement lease.
            guards.not_before_ms = guards.not_before_ms.max(Some(due));
        }
        guards
    }

    fn for_full(
        expected: Option<RecordControl>,
        next: RecordControl,
        deadline: Option<WriteDeadline>,
    ) -> Self {
        let Some(expected) = expected else {
            let mut guards = Self::from_deadline(deadline);
            for lease in [next.lease, next.inbox.lease].into_iter().flatten() {
                guards.tighten_lease(lease.expires_at_ms);
            }
            return guards;
        };
        let mut guards = Self::for_inbox(expected.inbox, next.inbox, deadline);
        guards.transition(
            expected.lease,
            next.lease,
            Release::payload(expected.fence == next.fence, deadline),
        );
        guards
    }

    fn transition(&mut self, old: Option<Lease>, new: Option<Lease>, release: Release) {
        let (until, after) = match (old, new) {
            (Some(old), Some(new)) if old == new => return,
            (Some(old), Some(new)) if old.token == new.token => (Some(old.expires_at_ms), None),
            (_, Some(new)) => (Some(new.expires_at_ms), old.map(|old| old.expires_at_ms)),
            (Some(old), None) => match release {
                Release::Cleanup => return,
                Release::Owner => (Some(old.expires_at_ms), None),
                Release::AfterExpiry => (None, Some(old.expires_at_ms)),
            },
            (None, None) => return,
        };
        if let Some(until) = until {
            self.tighten_lease(until);
        }
        self.not_before_ms = self.not_before_ms.max(after);
    }

    fn tighten_lease(&mut self, until: u64) {
        if self.expiry.is_none_or(|(current, _)| until <= current) {
            self.expiry = Some((until, WriteExpiry::Lease));
        }
    }

    #[cfg(any(feature = "postgres", feature = "redis"))]
    fn expires_at_ms(self) -> Option<u64> {
        self.expiry.map(|(until, _)| until)
    }

    #[cfg(any(feature = "postgres", feature = "redis"))]
    fn expiry_error(self) -> StoreError {
        match self.expiry {
            Some((_, expiry)) => expiry.error(),
            None => StoreError::Corrupt("write reported expiry without a deadline".into()),
        }
    }

    fn is_guarded(self) -> bool {
        self.expiry.is_some() || self.not_before_ms.is_some()
    }

    fn check_local(self, clock: &Clock, deadline: Option<WriteDeadline>) -> Result<(), StoreError> {
        if self.is_guarded() {
            let instant = Instant::now();
            let now = clock.now_at(instant);
            if let Some(until_ms) = self.not_before_ms
                && now < until_ms
            {
                return Err(StoreError::Busy { until_ms });
            }
            if let Some((until_ms, expiry)) = self.expiry
                && now >= until_ms
            {
                return Err(expiry.error());
            }
            // The caller's monotonic cutoff also applies even if the
            // backend's translation of epoch time is behind it.
            if let Some(deadline) = deadline
                && instant >= deadline.local
            {
                return Err(deadline.expiry_error());
            }
        }
        Ok(())
    }
}

fn validate_expected_control(expected: RecordControl) -> Result<(), StoreError> {
    // The encoder stores each lease fence only once. An impossible input
    // must not be silently normalized into matching CAS evidence.
    if !expected.has_valid_shape() {
        return Err(StoreError::Invalid(
            "invalid expected record control".into(),
        ));
    }
    Ok(())
}

fn validate_lease_cas(
    expected: RecordControl,
    next: RecordControl,
) -> Result<LeaseMutation, StoreError> {
    validate_expected_control(expected)?;
    let invalid = || StoreError::Invalid("invalid lease mutation".into());
    if expected.frozen
        || next.frozen
        || next.handoff_pending
        || next.state_revision != expected.state_revision
        || next.state_projection() != expected.state_projection()
        || expected.version.checked_add(1) != Some(next.version)
    {
        return Err(invalid());
    }
    if next.inbox != expected.inbox {
        if next.fence == expected.fence && next.lease == expected.lease {
            let extension = next.inbox
                == (InboxControl {
                    lease: next.inbox.lease,
                    ..expected.inbox
                })
                && valid_extension(expected.inbox.lease, next.inbox.lease)
                && (next.inbox.lease.is_none()
                    || expected.inbox.head.is_some_and(|head| head.active));
            if extension {
                return Ok(LeaseMutation::Inbox);
            }
            let replaces_attempt = match next.inbox.lease {
                Some(lease) => expected
                    .grant_inbox(lease)
                    .is_ok_and(|granted| granted == next),
                None => {
                    let mut refunded = expected.inbox;
                    refunded.lease.is_some()
                        && refunded.refund_attempt().is_ok()
                        && refunded == next.inbox
                }
            };
            if replaces_attempt {
                return Ok(LeaseMutation::Inbox);
            }
        }
        return Err(invalid());
    }
    if next.fence == expected.fence {
        if valid_extension(expected.lease, next.lease) {
            return Ok(LeaseMutation::Render);
        }
    } else if expected.fence.checked_add(1) == Some(next.fence)
        && next
            .lease
            .is_some_and(|lease| lease.matches_fence(next.fence))
    {
        return Ok(LeaseMutation::Render);
    }
    Err(invalid())
}

fn validate_state_cas(
    scope: &Scope,
    expected: RecordControl,
    next: &StateRow,
    inbox: Option<&Partition>,
) -> Result<RecordControl, StoreError> {
    validate_scope(scope)?;
    validate_expected_control(expected)?;
    let mut control = next.control;
    if expected.version.checked_add(1) != Some(control.version)
        || expected.frozen
        || control.frozen
        || control.handoff_pending
        || control.fence != expected.fence
        || control.inbox != expected.inbox
        || control.lease.is_some() && control.lease != expected.lease
        || control.state_revision != expected.state_revision
            && expected.state_revision.checked_add(1) != Some(control.state_revision)
    {
        return Err(StoreError::Invalid(
            "invalid application state mutation".into(),
        ));
    }
    next.state.validate_payload()?;
    control.project_state(&next.state);
    if let Some(inbox) = inbox {
        control.inbox = InboxControl::validated(scope, inbox.into())?;
        validate_inbox_lease_transition(expected.inbox, control.inbox)?;
    }
    Ok(control)
}

fn advance_handoff_counter(value: u64) -> Result<u64, StoreError> {
    value
        .checked_add(1)
        .ok_or_else(|| StoreError::Invalid("handoff revision or fence exhausted".into()))
}

fn fence_for_handoff(expected: RecordControl) -> Result<RecordControl, StoreError> {
    Ok(RecordControl {
        state_revision: advance_handoff_counter(expected.state_revision)?,
        fence: advance_handoff_counter(expected.fence)?,
        lease: None,
        inbox: InboxControl {
            fence: advance_handoff_counter(expected.inbox.fence)?,
            lease: None,
            ..expected.inbox
        },
        ..expected
    })
}

fn advance_version(version: u64) -> Result<u64, StoreError> {
    version
        .checked_add(1)
        .ok_or_else(|| StoreError::Invalid("version overflow".into()))
}

fn check_handoff_write_version(pending: bool, version: u64) -> Result<(), StoreError> {
    // Reserve the last representable version for confirmation or abort.
    if pending && version == u64::MAX {
        return Err(StoreError::Invalid(
            "chat handoff requires one more record version".into(),
        ));
    }
    Ok(())
}

fn validate_handoff_install(
    scope: &Scope,
    expected: &HandoffRow,
    state: &State,
    inbox: Option<&Partition>,
    handoff: &Metadata,
) -> Result<RecordControl, StoreError> {
    validate_scope(scope)?;
    let prior = validate_handoff_snapshot(scope, expected)?;
    let expected = expected.control;
    if expected.frozen || handoff.is_frozen() {
        return Err(StoreError::Invalid(
            "install requires an active handoff destination".into(),
        ));
    }
    if expected.handoff_readiness != HandoffReadiness::Ready {
        return Err(StoreError::Conflict);
    }
    let mut next = fence_for_handoff(expected)?;
    next.version = advance_version(expected.version)?;
    next.project_state(state);
    if next.handoff_readiness != HandoffReadiness::Ready {
        return Err(StoreError::Invalid(
            "handoff install cannot introduce pending render work".into(),
        ));
    }
    if let Some(inbox) = inbox {
        let control = InboxControl::validated(scope, inbox.into())?;
        if control.fence != next.inbox.fence || control.lease.is_some() {
            return Err(StoreError::Invalid(
                "invalid handoff inbox authority".into(),
            ));
        }
        next.inbox = control;
    }
    handoff.validate_install(scope, next.state_revision, prior)?;
    state.validate_payload()?;
    Ok(next)
}

fn validate_handoff_snapshot<'a>(
    scope: &Scope,
    expected: &'a HandoffRow,
) -> Result<&'a Metadata, StoreError> {
    let control = expected.control;
    validate_expected_control(control)?;
    let handoff = &expected.handoff;
    if handoff.is_pending() != control.handoff_pending || handoff.is_frozen() != control.frozen {
        return Err(handoff_snapshot_error());
    }
    handoff.validate_record(scope, control.state_revision)?;
    handoff.validate_frozen_cooldown(control.cooldown_until)?;
    Ok(handoff)
}

fn validate_handoff_cas(
    scope: &Scope,
    expected: &HandoffRow,
    handoff: &Metadata,
) -> Result<RecordControl, StoreError> {
    validate_scope(scope)?;
    let prior = validate_handoff_snapshot(scope, expected)?;
    let expected = expected.control;
    let frozen = handoff.is_frozen();
    let pending = handoff.is_pending();
    let freezing = !expected.frozen && pending;
    if !(freezing || expected.handoff_pending && !pending) {
        return Err(StoreError::Invalid("invalid handoff transition".into()));
    }
    let mut next = if freezing {
        expected.require_handoff_safe()?;
        fence_for_handoff(expected)?
    } else {
        expected
    };
    if !frozen {
        next.state_revision = advance_handoff_counter(expected.state_revision)?;
    }
    next.version = advance_version(expected.version)?;
    next.frozen = frozen;
    next.handoff_pending = pending;
    check_handoff_write_version(pending, next.version)?;
    handoff.validate_record(scope, next.state_revision)?;
    handoff.validate_frozen_cooldown(next.cooldown_until)?;
    handoff.validate_source_transition(prior)?;
    Ok(next)
}

fn validate_inbox_cas(
    scope: &Scope,
    expected: RecordControl,
    inbox: &Partition,
) -> Result<RecordControl, StoreError> {
    validate_scope(scope)?;
    validate_expected_control(expected)?;
    let version = advance_version(expected.version)?;
    let inbox = InboxControl::validated(scope, inbox.into())?;
    if expected.frozen && inbox.lease.is_some() {
        return Err(StoreError::Invalid(
            "cannot install an inbox lease on a frozen scope".into(),
        ));
    }
    validate_inbox_lease_transition(expected.inbox, inbox)?;
    check_handoff_write_version(expected.handoff_pending, version)?;
    Ok(RecordControl {
        version,
        inbox,
        ..expected
    })
}

pub(crate) fn validate_page(limit: usize) -> Result<(), StoreError> {
    if !(1..=1024).contains(&limit) {
        return Err(StoreError::Invalid("page size must be 1..=1024".into()));
    }
    Ok(())
}

pub(super) fn validate_load_batch(len: usize) -> Result<(), StoreError> {
    if !(1..=MAX_LOAD_BATCH).contains(&len) {
        return Err(StoreError::Invalid(format!(
            "record batch size must be 1..={MAX_LOAD_BATCH}"
        )));
    }
    Ok(())
}

/// Adapt the next read size to local payloads, without merging snapshots.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BatchSize {
    limit: u8,
    rejected_at: u8,
    retry_floor: u8,
    // Negative credit spaces out probes after a failed one-slot increase.
    growth_credit: i8,
}

impl Default for BatchSize {
    fn default() -> Self {
        Self {
            limit: Self::MAX_COUNT,
            rejected_at: Self::UNKNOWN_CEILING,
            retry_floor: 0,
            growth_credit: 0,
        }
    }
}

impl BatchSize {
    const MAX_COUNT: u8 = MAX_LOAD_BATCH as u8;
    const UNKNOWN_CEILING: u8 = {
        assert!(MAX_LOAD_BATCH < u8::MAX as usize);
        Self::MAX_COUNT + 1
    };
    const GROW_AFTER: i8 = 4;

    pub(crate) fn count(&self, available: usize) -> usize {
        available.min(usize::from(self.limit))
    }

    fn reject(&mut self, count: u8) {
        self.rejected_at = self.rejected_at.min(count);
        let half = count.div_ceil(2);
        let retry_floor = std::mem::take(&mut self.retry_floor);
        if (half..count).contains(&retry_floor) {
            // A successful prefix is better evidence than halving only if
            // it tested at least as many slots as the halved request.
            self.limit = retry_floor;
            self.growth_credit = if count == retry_floor + 1 {
                -Self::GROW_AFTER
            } else {
                0
            };
        } else {
            self.limit = half;
            self.growth_credit = 0;
        }
    }

    fn accept(&mut self, count: u8) {
        if count >= self.rejected_at {
            self.rejected_at = Self::UNKNOWN_CEILING;
        }
        if count < self.limit {
            // A page can clip a growth probe. Its successful prefix still
            // raises the fallback, without earning full-batch growth credit.
            self.retry_floor = self.retry_floor.max(count);
            return;
        }
        self.retry_floor = 0;
        if self.limit == Self::MAX_COUNT {
            return;
        }
        self.growth_credit += 1;
        if self.growth_credit == Self::GROW_AFTER {
            self.growth_credit = 0;
            self.retry_floor = self.limit;
            // Search below a known rejection first. At the boundary, probe
            // it again to recover when subsequent records are smaller.
            self.limit = if self.rejected_at == Self::UNKNOWN_CEILING {
                self.limit.saturating_mul(2).min(Self::MAX_COUNT)
            } else {
                self.limit.midpoint(self.rejected_at).max(self.limit + 1)
            };
        }
    }

    pub(crate) async fn load<
        'a,
        T,
        E: From<StoreError>,
        F: Future<Output = Result<T, StoreError>>,
    >(
        &mut self,
        scopes: &'a [Scope],
        mut load: impl FnMut(&'a [Scope]) -> F,
        mut check_retry: impl FnMut() -> Result<(), E>,
    ) -> (usize, Result<T, E>) {
        loop {
            let count = self.count(scopes.len());
            let result = load(&scopes[..count]).await;
            match &result {
                Err(StoreError::BatchCapacity) if count > 1 => {
                    self.reject(count as u8);
                    // A ready error may have used up the caller's IO window
                    // without yielding to its outer timeout or cancellation.
                    if let Err(error) = check_retry() {
                        return (self.count(scopes.len()), Err(error));
                    }
                    continue;
                }
                Err(_) => self.growth_credit = self.growth_credit.min(0),
                Ok(_) => self.accept(count as u8),
            }
            return (count, result.map_err(E::from));
        }
    }
}

#[cfg(any(feature = "redb", feature = "redis", feature = "postgres"))]
const _: () = assert!(MAX_LOAD_BATCH <= u16::BITS as usize);

#[cfg(any(feature = "redb", feature = "redis", feature = "postgres"))]
struct BatchKey {
    bytes: std::ops::Range<usize>,
    slots: u16,
}

#[cfg(any(feature = "redb", feature = "redis", feature = "postgres"))]
struct BatchKeys {
    encoded: String,
    keys: [BatchKey; MAX_LOAD_BATCH],
    len: usize,
    count: usize,
}

#[cfg(any(feature = "redb", feature = "redis", feature = "postgres"))]
impl BatchKeys {
    fn with_limit(
        scopes: &[Scope],
        max_key_bytes: usize,
        max_batch_bytes: usize,
    ) -> Result<Self, StoreError> {
        let len = scopes.len();
        validate_load_batch(len)?;
        // Preserve the point-read limit for a singleton, even when a legal
        // key would be too large for multi-scope request staging.
        let budget = if len == 1 {
            max_key_bytes
        } else {
            max_batch_bytes
        }
        .min(isize::MAX as usize);
        let mut remaining = Some(budget);
        let mut groups = [0u16; MAX_LOAD_BATCH];
        let mut strictly_ordered = true;
        for (index, scope) in scopes.iter().enumerate() {
            // A strictly increasing prefix cannot contain a duplicate.
            strictly_ordered = strictly_ordered && (index == 0 || &scopes[index - 1] < scope);
            let first = if strictly_ordered {
                index
            } else {
                scopes[..index]
                    .iter()
                    .position(|candidate| candidate == scope)
                    .unwrap_or(index)
            };
            if first == index {
                let bytes = validated_key_len(scope, max_key_bytes)?;
                // Validate the rest of the input even if it cannot fit, so
                // the caller doesn't split and retry an invalid batch.
                remaining = remaining.and_then(|remaining| remaining.checked_sub(bytes));
            }
            groups[first] |= 1 << index;
        }
        let size = budget - remaining.ok_or(StoreError::BatchCapacity)?;
        let mut encoded = String::new();
        encoded
            .try_reserve_exact(size)
            .map_err(|_| StoreError::Unavailable("allocating batch scope keys failed".into()))?;
        let mut keys = [const {
            BatchKey {
                bytes: 0..0,
                slots: 0,
            }
        }; MAX_LOAD_BATCH];
        let mut count = 0;
        for (scope, slots) in scopes.iter().zip(groups) {
            if slots != 0 {
                let start = encoded.len();
                scope.append_storage_key(&mut encoded);
                keys[count] = BatchKey {
                    bytes: start..encoded.len(),
                    slots,
                };
                count += 1;
            }
        }
        // Keep backend probes in encoded-key order (different from Scope's order).
        keys[..count]
            .sort_unstable_by(|a, b| encoded[a.bytes.clone()].cmp(&encoded[b.bytes.clone()]));
        Ok(Self {
            encoded,
            keys,
            len,
            count,
        })
    }

    fn groups(&self) -> impl Iterator<Item = BatchKeyGroup<'_>> {
        self.keys[..self.count].iter().map(|group| BatchKeyGroup {
            index: group.slots.trailing_zeros() as usize,
            key: &self.encoded[group.bytes.clone()],
            duplicates: group.slots & (group.slots - 1),
        })
    }

    fn empty_records<T>(&self) -> Vec<Option<T>> {
        (0..self.len).map(|_| None).collect()
    }

    // Materialize independent duplicates only once the distinct rows and
    // backend reply have been validated. Missing duplicates are already None.
    fn finish<T: Clone>(&self, mut records: Vec<Option<T>>) -> Vec<Option<T>> {
        if self.count != self.len {
            for group in self.groups() {
                if group.duplicates == 0 {
                    continue;
                }
                let (primary, remaining) = records.split_at_mut(group.index + 1);
                let Some(record) = &primary[group.index] else {
                    continue;
                };
                let mut duplicates = group.duplicates;
                while duplicates != 0 {
                    let index = duplicates.trailing_zeros() as usize;
                    remaining[index - group.index - 1] = Some(record.clone());
                    duplicates &= duplicates - 1;
                }
            }
        }
        records
    }
}

#[cfg(any(feature = "redb", feature = "redis", feature = "postgres"))]
struct BatchKeyGroup<'a> {
    index: usize,
    key: &'a str,
    duplicates: u16,
}

pub struct MemoryStore {
    records: Mutex<MemoryRecords>,
    clock: Clock,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self {
            records: Mutex::default(),
            clock: Clock::new(),
        }
    }
}

#[derive(Default)]
struct MemoryRecords {
    // Positions remain stable: Store can replace but cannot remove rows.
    positions: HashMap<Arc<Scope>, usize>,
    // Keep the typed scope in the ordered leaf so paging need not touch records.
    ordered: BTreeMap<Arc<str>, (Arc<Scope>, usize)>,
    ready: BTreeMap<ReadyCursor, (Arc<Scope>, usize)>,
    rows: Vec<MemoryRow>,
}

struct MemoryRow {
    key: Arc<str>,
    ready_at: Option<u64>,
    record: PinnedRecord,
}

/// A memory snapshot's shared inbox payload. The control owns head attempts and lease state.
#[derive(Clone)]
pub(crate) struct InboxBody {
    pub(crate) next_sequence: u64,
    pub(crate) queue: VecDeque<Entry>,
    pub(crate) receipts: ReceiptLog,
    pub(crate) jobs: BTreeMap<JobId, Job>,
    pub(crate) draft_stops: VecDeque<DraftStop>,
}

impl InboxBody {
    fn view(&self, control: InboxControl) -> InboxView<'_> {
        InboxView {
            next_sequence: self.next_sequence,
            fence: control.fence,
            lease: control.lease,
            head_attempts: control.head_attempts(),
            queue: &self.queue,
            receipts: &self.receipts,
            jobs: &self.jobs,
            draft_stops: &self.draft_stops,
        }
    }

    fn into_partition(self, control: InboxControl) -> Partition {
        Partition {
            next_sequence: self.next_sequence,
            fence: control.fence,
            lease: control.lease,
            head_attempts: control.head_attempts(),
            queue: self.queue,
            receipts: self.receipts,
            jobs: self.jobs,
            draft_stops: self.draft_stops,
        }
    }
}

impl From<&Partition> for InboxBody {
    fn from(inbox: &Partition) -> Self {
        Self {
            next_sequence: inbox.next_sequence,
            queue: inbox.queue.clone(),
            receipts: inbox.receipts.clone(),
            jobs: inbox.jobs.clone(),
            draft_stops: inbox.draft_stops.clone(),
        }
    }
}

impl From<Partition> for InboxBody {
    fn from(inbox: Partition) -> Self {
        Self {
            next_sequence: inbox.next_sequence,
            queue: inbox.queue,
            receipts: inbox.receipts,
            jobs: inbox.jobs,
            draft_stops: inbox.draft_stops,
        }
    }
}

#[derive(Clone)]
pub(crate) struct PinnedRecord {
    control: RecordControl,
    state: Arc<State>,
    inbox: Arc<InboxBody>,
    handoff: Arc<Metadata>,
}

impl PinnedRecord {
    pub(crate) fn view(&self) -> RecordView<'_> {
        RecordView {
            version: self.control.version,
            state_revision: self.control.state_revision,
            fence: self.control.fence,
            lease: self.control.lease,
            state: &self.state,
            inbox: self.inbox.view(self.control.inbox),
            handoff: &self.handoff,
        }
    }

    fn pin_inbox(&self) -> PinnedInbox {
        PinnedInbox {
            control: self.control,
            inbox: Arc::clone(&self.inbox),
        }
    }

    fn into_owned(self) -> Record {
        Record {
            version: self.control.version,
            state_revision: self.control.state_revision,
            fence: self.control.fence,
            lease: self.control.lease,
            state: Arc::unwrap_or_clone(self.state),
            inbox: Arc::unwrap_or_clone(self.inbox).into_partition(self.control.inbox),
            handoff: Arc::unwrap_or_clone(self.handoff),
        }
    }
}

pub(crate) struct PinnedInbox {
    pub(crate) control: RecordControl,
    inbox: Arc<InboxBody>,
}

impl PinnedInbox {
    pub(crate) fn view(&self) -> InboxView<'_> {
        self.inbox.view(self.control.inbox)
    }

    pub(crate) fn into_owned(self) -> InboxRow {
        InboxRow {
            control: self.control,
            inbox: Arc::unwrap_or_clone(self.inbox).into_partition(self.control.inbox),
        }
    }
}

#[allow(clippy::large_enum_variant)]
pub(crate) enum InboxProposal {
    Pinned(PinnedInbox),
    Owned(InboxRow),
}

impl InboxProposal {
    pub(crate) fn control(&self) -> RecordControl {
        match self {
            Self::Pinned(row) => row.control,
            Self::Owned(row) => row.control,
        }
    }

    pub(crate) fn view(&self) -> InboxView<'_> {
        match self {
            Self::Pinned(row) => row.view(),
            Self::Owned(row) => (&row.inbox).into(),
        }
    }

    pub(crate) fn into_partition(self) -> Partition {
        match self {
            Self::Pinned(row) => Arc::unwrap_or_clone(row.inbox).into_partition(row.control.inbox),
            Self::Owned(row) => row.inbox,
        }
    }

    pub(crate) fn into_owned(self) -> InboxRow {
        match self {
            Self::Pinned(row) => row.into_owned(),
            Self::Owned(row) => row,
        }
    }

    pub(crate) fn to_mut(&mut self) -> &mut InboxRow {
        if matches!(self, Self::Pinned(_)) {
            let old = std::mem::replace(self, Self::Owned(InboxRow::default()));
            *self = Self::Owned(old.into_owned());
        }
        let Self::Owned(row) = self else {
            unreachable!("inbox proposal was materialized")
        };
        row
    }
}

impl MemoryRecords {
    fn get(&self, scope: &Scope) -> Option<&MemoryRow> {
        self.positions.get(scope).map(|&index| &self.rows[index])
    }

    fn matching_index(&self, scope: &Scope, expected: RecordControl) -> Option<usize> {
        let &index = self.positions.get(scope)?;
        (self.rows[index].record.control == expected).then_some(index)
    }

    fn replace_inbox(
        &mut self,
        index: usize,
        control: RecordControl,
        inbox: Arc<InboxBody>,
    ) -> Arc<InboxBody> {
        let row = &mut self.rows[index].record;
        row.control = control;
        let previous = std::mem::replace(&mut row.inbox, inbox);
        self.set_ready_at(index, control.ready_at_ms());
        previous
    }

    fn set_ready_at(&mut self, index: usize, ready_at: Option<u64>) {
        let current = &mut self.rows[index];
        if current.ready_at == ready_at {
            return;
        }
        let key = &current.key;
        if let Some(at_ms) = std::mem::replace(&mut current.ready_at, ready_at) {
            self.ready
                .remove(&ReadyCursor::after_key(at_ms, Arc::clone(key)));
        }
        if let Some(at_ms) = ready_at {
            let (scope, _) = self.ordered.get(key).expect("existing scope");
            self.ready.insert(
                ReadyCursor::after_key(at_ms, Arc::clone(key)),
                (Arc::clone(scope), index),
            );
        }
    }
}

pub(crate) struct MemorySnapshot {
    pub(crate) scope: Arc<Scope>,
    pub(crate) record: PinnedRecord,
}

impl MemoryStore {
    fn lock(&self) -> Result<MutexGuard<'_, MemoryRecords>, StoreError> {
        self.records
            .lock()
            .map_err(|e| StoreError::Unavailable(e.to_string()))
    }

    #[cfg(test)]
    pub(crate) fn set_version_for_test(&self, scope: &Scope, version: u64) {
        let mut records = self.lock().unwrap();
        let index = records.positions[scope];
        records.rows[index].record.control.version = version;
    }

    #[cfg(test)]
    pub(crate) fn clock_for_test(&self) -> &Clock {
        &self.clock
    }

    fn pin(&self, scope: &Scope) -> Result<Option<PinnedRecord>, StoreError> {
        validate_scope(scope)?;
        Ok(self.lock()?.get(scope).map(|row| row.record.clone()))
    }

    fn pin_if_changed(
        &self,
        scope: &Scope,
        known: Option<u64>,
    ) -> Result<RecordUpdate<PinnedRecord>, StoreError> {
        validate_scope(scope)?;
        let records = self.lock()?;
        let row = records.get(scope);
        Ok(if row.map(|row| row.record.control.version) == known {
            RecordUpdate::Unchanged
        } else {
            RecordUpdate::Changed(row.map(|row| row.record.clone()))
        })
    }

    fn pin_state(&self, scope: &Scope) -> Result<Option<(RecordControl, Arc<State>)>, StoreError> {
        validate_scope(scope)?;
        Ok(self
            .lock()?
            .get(scope)
            .map(|row| (row.record.control, Arc::clone(&row.record.state))))
    }

    pub(crate) fn pin_inbox(&self, scope: &Scope) -> Result<Option<PinnedInbox>, StoreError> {
        validate_scope(scope)?;
        Ok(self.lock()?.get(scope).map(|row| row.record.pin_inbox()))
    }

    /// Settle the head of an unshared queue, including any matching schedule.
    /// A body pinned by readers uses the detached proposal path.
    fn complete_inbox_head(
        &self,
        scope: &Scope,
        fence: EventFence,
        clock: &Clock,
        budget: StorageBudget,
        retention: ReceiptRetention,
    ) -> Result<Option<(InboxControl, u64)>, StoreError> {
        validate_scope(scope)?;
        let mut records = self.lock()?;
        let &index = records.positions.get(scope).ok_or(StoreError::LeaseLost)?;
        let row = &mut records.rows[index].record;
        let expected = row.control;
        let now = clock.now();
        let lease = expected.inbox.require_lease(fence, now)?;
        let Some(body) = Arc::get_mut(&mut row.inbox) else {
            return Ok(None);
        };
        let entry = &body.queue[0];

        let (head, head_due_at) = body.queue.get(1).map_or((None, None), |entry| {
            let (head, due) = InboxHead::project(
                entry.into(),
                crate::scheduler::entry_active(&body.jobs, entry),
                0,
            );
            (Some(head), due)
        });
        // The next entry cannot reference the same revision as the head.
        // Its activity is therefore unaffected by this schedule transition.
        let finish = crate::scheduler::prepare_finish(
            &mut body.jobs,
            entry,
            ReceiptOutcome::Completed,
            now,
        )?;
        let next_schedule_at = expected
            .inbox
            .next_schedule_at()
            .into_iter()
            .chain(finish.as_ref().and_then(|finish| finish.next_due_at()))
            .min();
        let inbox = InboxControl {
            lease: None,
            head,
            head_due_at,
            next_schedule_at,
            queued_job_count: expected.inbox.queued_job_count - u64::from(entry.job.is_some()),
            ..expected.inbox
        };
        let next = RecordControl {
            version: advance_version(expected.version)?,
            inbox,
            ..expected
        };
        let deadline = Some(WriteDeadline::from_clock(clock, lease.expires_at_ms)?);
        budget.check()?;
        WriteGuards::for_inbox(expected.inbox, inbox, deadline)
            .check_local(&self.clock, deadline)?;
        body.receipts.push(Receipt {
            id: entry.envelope.id.clone(),
            sequence: entry.sequence,
            finished_at_ms: now,
            outcome: ReceiptOutcome::Completed,
        })?;
        if let Some(finish) = finish {
            finish.apply();
        }
        let completed = body.queue.pop_front();
        retention.prune(
            &mut body.receipts,
            &mut body.draft_stops,
            retention.cutoff(now),
        );
        row.control = next;
        records.set_ready_at(index, next.ready_at_ms());
        drop(records);
        drop(completed);
        Ok(Some((inbox, now)))
    }

    /// Move only a successful proposal into the existing row. A definite miss
    /// leaves the proposal intact so the caller can recover its input.
    fn compare_exchange_inbox_mut(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: &mut Partition,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let control = validate_inbox_cas(scope, expected, next)?;
        let mut records = self.lock()?;
        let Some(index) = records.matching_index(scope, expected) else {
            return Ok(false);
        };
        WriteGuards::for_inbox(expected.inbox, control.inbox, deadline)
            .check_local(&self.clock, deadline)?;
        let inbox = Arc::new(InboxBody::from(std::mem::take(next)));
        let previous = records.replace_inbox(index, control, inbox);
        drop(records);
        drop(previous);
        Ok(true)
    }

    fn compare_exchange_state_with(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: &StateRow,
        inbox: Option<Cow<'_, Partition>>,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let control = validate_state_cas(scope, expected, next, inbox.as_deref())?;
        let guards = WriteGuards::for_state(expected, control, deadline);
        let index = {
            let records = self.lock()?;
            let Some(index) = records.matching_index(scope, expected) else {
                return Ok(false);
            };
            guards.check_local(&self.clock, deadline)?;
            index
        };
        // Prepare payloads outside the lock. The repository's owned inbox
        // can move its queue, receipt and job buffers directly into the row.
        let state = Arc::new(next.state.clone());
        let inbox = inbox.map(|inbox| {
            Arc::new(match inbox {
                Cow::Borrowed(inbox) => InboxBody::from(inbox),
                Cow::Owned(inbox) => InboxBody::from(inbox),
            })
        });
        let mut records = self.lock()?;
        let row = &mut records.rows[index].record;
        if row.control != expected {
            return Ok(false);
        }
        guards.check_local(&self.clock, deadline)?;
        let previous = std::mem::replace(&mut row.state, state);
        let previous_inbox = if let Some(inbox) = inbox {
            Some(records.replace_inbox(index, control, inbox))
        } else {
            row.control = control;
            None
        };
        drop(records);
        drop(previous);
        drop(previous_inbox);
        Ok(true)
    }

    pub(crate) fn pin_batch(
        &self,
        scopes: &[Scope],
    ) -> Result<[Option<PinnedInbox>; MAX_LOAD_BATCH], StoreError> {
        self.pin_batch_with(scopes, PinnedRecord::pin_inbox)
    }

    fn pin_batch_with<T>(
        &self,
        scopes: &[Scope],
        pin: impl Fn(&PinnedRecord) -> T,
    ) -> Result<[Option<T>; MAX_LOAD_BATCH], StoreError> {
        validate_load_batch(scopes.len())?;
        for scope in scopes {
            validate_scope(scope)?;
        }
        let mut snapshots = [const { None }; MAX_LOAD_BATCH];
        let records = self.lock()?;
        for (slot, scope) in snapshots.iter_mut().zip(scopes) {
            *slot = records.get(scope).map(|row| pin(&row.record));
        }
        Ok(snapshots)
    }

    /// Pin an ordered prefix without copying or decoding record contents.
    pub(crate) fn scan_records(
        &self,
        limit: usize,
    ) -> Result<(Vec<MemorySnapshot>, bool), StoreError> {
        validate_page(limit)?;
        let records = self.lock()?;
        Ok((
            records
                .ordered
                .values()
                .take(limit)
                .map(|(scope, index)| MemorySnapshot {
                    scope: Arc::clone(scope),
                    record: records.rows[*index].record.clone(),
                })
                .collect(),
            records.rows.len() > limit,
        ))
    }

    // Borrowed proposals are cloned outside the lock. An owned proposal is
    // moved only after the complete control and write guards still match.
    fn compare_exchange_record(
        &self,
        scope: &Scope,
        expected: Option<RecordControl>,
        proposal: &mut Cow<'_, Record>,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        validate_scope(scope)?;
        let control = proposal.validated_control(scope)?;
        validate_cas(expected, control)?;
        let guards = WriteGuards::for_full(expected, control, deadline);
        let (index, mut retained_handoff) = {
            let records = self.lock()?;
            let index = records.positions.get(scope).copied();
            let current = index.map(|index| &records.rows[index].record);
            if current.map(|record| record.control) != expected {
                return Ok(false);
            }
            let retained_handoff = if let Some(record) = current {
                if record.handoff.as_ref() != &proposal.handoff {
                    return Err(handoff_replacement_error());
                }
                Some(Arc::clone(&record.handoff))
            } else {
                None
            };
            guards.check_local(&self.clock, deadline)?;
            (index, retained_handoff)
        };
        let borrowed = match proposal {
            Cow::Borrowed(next) => Some(PinnedRecord {
                control,
                state: Arc::new(next.state.clone()),
                inbox: Arc::new(InboxBody::from(&next.inbox)),
                handoff: retained_handoff
                    .take()
                    .unwrap_or_else(|| Arc::new(next.handoff.clone())),
            }),
            Cow::Owned(_) => None,
        };
        let pin = || {
            borrowed.unwrap_or_else(|| {
                let Cow::Owned(Record {
                    state,
                    inbox,
                    handoff,
                    ..
                }) = std::mem::take(proposal)
                else {
                    unreachable!("borrowed proposal was already pinned");
                };
                PinnedRecord {
                    control,
                    state: Arc::new(state),
                    inbox: Arc::new(InboxBody::from(inbox)),
                    handoff: retained_handoff.unwrap_or_else(|| Arc::new(handoff)),
                }
            })
        };
        let ready_at = control.ready_at_ms();
        if let Some((index, expected)) = index.zip(expected) {
            let mut records = self.lock()?;
            let current = &mut records.rows[index].record;
            if current.control != expected {
                return Ok(false);
            }
            guards.check_local(&self.clock, deadline)?;
            let previous = std::mem::replace(current, pin());
            records.set_ready_at(index, ready_at);
            // A replaced record may own a large inbox or application payload.
            drop(records);
            drop(previous);
            return Ok(true);
        }

        // Prepare the immutable keys only for a new row, off the shared lock.
        let key = Arc::<str>::from(scope.storage_key());
        let scope = Arc::new(scope.clone());
        let mut records = self.lock()?;
        let MemoryRecords {
            positions,
            ordered,
            ready,
            rows,
        } = &mut *records;
        let hash_map::Entry::Vacant(position) = positions.entry(scope) else {
            return Ok(false);
        };
        guards.check_local(&self.clock, deadline)?;
        let index = rows.len();
        let scope = Arc::clone(position.key());
        if let Some(at_ms) = ready_at {
            ready.insert(
                ReadyCursor::after_key(at_ms, Arc::clone(&key)),
                (Arc::clone(&scope), index),
            );
        }
        rows.push(MemoryRow {
            key: Arc::clone(&key),
            ready_at,
            record: pin(),
        });
        ordered.insert(key, (scope, index));
        position.insert(index);
        Ok(true)
    }
}

#[async_trait]
impl Store for MemoryStore {
    async fn load(&self, scope: &Scope) -> Result<Option<Record>, StoreError> {
        Ok(self.pin(scope)?.map(PinnedRecord::into_owned))
    }

    async fn load_if_changed(
        &self,
        scope: &Scope,
        known: Option<u64>,
    ) -> Result<RecordUpdate, StoreError> {
        Ok(match self.pin_if_changed(scope, known)? {
            RecordUpdate::Unchanged => RecordUpdate::Unchanged,
            RecordUpdate::Changed(row) => RecordUpdate::Changed(row.map(PinnedRecord::into_owned)),
        })
    }

    async fn load_batch(&self, scopes: &[Scope]) -> Result<Vec<Option<Record>>, StoreError> {
        Ok(self
            .pin_batch_with(scopes, Clone::clone)?
            .into_iter()
            .take(scopes.len())
            .map(|row| row.map(PinnedRecord::into_owned))
            .collect())
    }

    async fn load_control(&self, scope: &Scope) -> Result<Option<RecordControl>, StoreError> {
        validate_scope(scope)?;
        Ok(self.lock()?.get(scope).map(|row| row.record.control))
    }

    async fn load_handoff(&self, scope: &Scope) -> Result<Option<HandoffRow>, StoreError> {
        validate_scope(scope)?;
        let pinned = self
            .lock()?
            .get(scope)
            .map(|row| (row.record.control, Arc::clone(&row.record.handoff)));
        pinned
            .map(|(control, metadata)| {
                control.restore_handoff(scope, Arc::unwrap_or_clone(metadata))
            })
            .transpose()
    }

    async fn load_handoff_destination(
        &self,
        scope: &Scope,
        revision: Option<u64>,
        additional_jobs: usize,
        now_ms: u64,
    ) -> Result<Option<HandoffDestinationRow>, StoreError> {
        validate_scope(scope)?;
        let pinned = self.lock()?.get(scope).map(|row| {
            let record = &row.record;
            (
                record.control,
                Arc::clone(&record.handoff),
                record
                    .control
                    .handoff_destination_loads_bodies(revision, additional_jobs, now_ms)
                    .then(|| {
                        (
                            Arc::clone(&record.state),
                            (additional_jobs != 0).then(|| Arc::clone(&record.inbox)),
                        )
                    }),
            )
        });
        pinned
            .map(|(control, handoff, bodies)| {
                Ok(HandoffDestinationRow {
                    row: control.restore_handoff(scope, Arc::unwrap_or_clone(handoff))?,
                    bodies: bodies.map(|(state, inbox)| HandoffDestinationBodies {
                        state: Arc::unwrap_or_clone(state),
                        inbox: inbox
                            .map(|body| Arc::unwrap_or_clone(body).into_partition(control.inbox)),
                    }),
                })
            })
            .transpose()
    }

    async fn compare_exchange_handoff_install(
        &self,
        scope: &Scope,
        expected: &HandoffRow,
        state: State,
        inbox: Option<Partition>,
        handoff: Metadata,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let next = validate_handoff_install(scope, expected, &state, inbox.as_ref(), &handoff)?;
        let prior = &expected.handoff;
        let expected = expected.control;
        let guards = WriteGuards::for_full(Some(expected), next, deadline);
        let mut records = self.lock()?;
        let Some(index) = records.matching_index(scope, expected) else {
            return Ok(false);
        };
        // Check the witness before sampling write authority, like the durable stores.
        let record = &mut records.rows[index].record;
        if record.handoff.as_ref() != prior {
            return Err(handoff_snapshot_error());
        }
        guards.check_local(&self.clock, deadline)?;
        let previous_state = std::mem::replace(&mut record.state, Arc::new(state));
        let previous_handoff = std::mem::replace(&mut record.handoff, Arc::new(handoff));
        let previous_inbox = inbox
            .map(|inbox| std::mem::replace(&mut record.inbox, Arc::new(InboxBody::from(inbox))));
        record.control = next;
        records.set_ready_at(index, next.ready_at_ms());
        drop(records);
        drop((previous_state, previous_inbox, previous_handoff));
        Ok(true)
    }

    async fn compare_exchange_handoff(
        &self,
        scope: &Scope,
        expected: &HandoffRow,
        handoff: Metadata,
        deadline: Option<WriteDeadline>,
    ) -> Result<Option<RecordControl>, StoreError> {
        let next = validate_handoff_cas(scope, expected, &handoff)?;
        let prior = &expected.handoff;
        let expected = expected.control;
        let guards = WriteGuards::for_full(Some(expected), next, deadline);
        let mut records = self.lock()?;
        let Some(index) = records.matching_index(scope, expected) else {
            return Ok(None);
        };
        let record = &mut records.rows[index].record;
        if record.handoff.as_ref() != prior {
            return Err(handoff_snapshot_error());
        }
        guards.check_local(&self.clock, deadline)?;
        let previous = std::mem::replace(&mut record.handoff, Arc::new(handoff));
        record.control = next;
        records.set_ready_at(index, next.ready_at_ms());
        drop(records);
        drop(previous);
        Ok(Some(next))
    }

    async fn load_state(&self, scope: &Scope) -> Result<Option<StateRow>, StoreError> {
        Ok(self.pin_state(scope)?.map(|(control, state)| StateRow {
            control,
            state: Arc::unwrap_or_clone(state),
        }))
    }

    async fn load_states(&self, scopes: &[Scope]) -> Result<Vec<Option<StateRow>>, StoreError> {
        Ok(self
            .pin_batch_with(scopes, |row| (row.control, Arc::clone(&row.state)))?
            .into_iter()
            .take(scopes.len())
            .map(|row| {
                row.map(|(control, state)| StateRow {
                    control,
                    state: Arc::unwrap_or_clone(state),
                })
            })
            .collect())
    }

    async fn compare_exchange_state(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: &StateRow,
        inbox: Option<&Partition>,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        self.compare_exchange_state_with(scope, expected, next, inbox.map(Cow::Borrowed), deadline)
    }

    async fn compare_exchange_lease(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: RecordControl,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let mutation = validate_lease_cas(expected, next)?;
        validate_scope(scope)?;
        let mut records = self.lock()?;
        let Some(index) = records.matching_index(scope, expected) else {
            return Ok(false);
        };
        let guards = WriteGuards::for_lease(mutation, expected, next, deadline);
        guards.check_local(&self.clock, deadline)?;
        records.rows[index].record.control = next;
        if mutation == LeaseMutation::Inbox {
            records.set_ready_at(index, next.ready_at_ms());
        }
        Ok(true)
    }

    async fn compare_exchange(
        &self,
        scope: &Scope,
        expected: Option<RecordControl>,
        next: &Record,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        self.compare_exchange_record(scope, expected, &mut Cow::Borrowed(next), deadline)
    }

    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Page, StoreError> {
        validate_page(limit)?;
        let (scopes, last) = {
            let records = self.lock()?;
            let start = after
                .map(std::ops::Bound::Excluded)
                .unwrap_or(std::ops::Bound::Unbounded);
            // After a cursor, the size of the entire map says nothing about
            // the remaining page. Grow with the rows actually visited.
            let mut scopes = Vec::with_capacity(if after.is_none() {
                limit.min(records.rows.len())
            } else {
                0
            });
            let mut last = None;
            for (key, (scope, _)) in records
                .ordered
                .range::<str, _>((start, std::ops::Bound::Unbounded))
                .take(limit)
            {
                scopes.push(Arc::clone(scope));
                if scopes.len() == limit {
                    last = Some(Arc::clone(key));
                }
            }
            (scopes, last)
        };
        // The ordered map and its validated key/scope pairs establish the
        // same page invariants as decoding an external backend's keys.
        Ok(Page {
            scopes: scopes.into_iter().map(|scope| (*scope).clone()).collect(),
            next: last.map(|key| key.to_string()),
            bounds: ScanBounds::new(after, limit),
        })
    }

    async fn scan_ready(
        &self,
        after: Option<&ReadyCursor>,
        now_ms: u64,
        limit: usize,
    ) -> Result<ReadyPage, StoreError> {
        use std::ops::Bound::{Excluded, Unbounded};

        validate_page(limit)?;
        let start = after.map_or(Unbounded, Excluded);
        let (scopes, last, next_due_ms) = {
            let records = self.lock()?;
            let mut scopes = Vec::new();
            let mut last = None;
            let mut next_due_ms = None;
            for (cursor, (scope, index)) in records
                .ready
                .range::<ReadyCursor, _>((start, Unbounded))
                .take(limit)
            {
                if cursor.at_ms > now_ms {
                    next_due_ms = Some(cursor.at_ms);
                    break;
                }
                scopes.push((Arc::clone(scope), records.rows[*index].record.control.inbox));
                if scopes.len() == limit {
                    last = Some(cursor.clone());
                }
            }
            (scopes, last, next_due_ms)
        };
        Ok(ReadyPage {
            rows: scopes
                .into_iter()
                .map(|(scope, inbox)| ((*scope).clone(), inbox))
                .collect(),
            next: last,
            next_due_ms,
            after: after.cloned(),
            now_ms,
            limit,
        })
    }

    async fn load_inboxes(&self, scopes: &[Scope]) -> Result<Vec<Option<InboxRow>>, StoreError> {
        Ok(self
            .pin_batch(scopes)?
            .into_iter()
            .take(scopes.len())
            .map(|row| row.map(PinnedInbox::into_owned))
            .collect())
    }

    async fn load_inbox_head(
        &self,
        scope: &Scope,
        now_ms: u64,
        max_attempts: Option<u32>,
        budget: StorageBudget,
    ) -> Result<Option<InboxHeadRow>, StoreError> {
        budget.check()?;
        validate_scope(scope)?;
        let records = self.lock()?;
        budget.check()?;
        Ok(records.get(scope).map(|row| InboxHeadRow {
            control: row.record.control,
            entry: row
                .record
                .inbox
                .queue
                .front()
                .filter(|_| row.record.control.needs_claim_head(now_ms, max_attempts))
                .cloned(),
        }))
    }

    async fn load_retired_inbox(
        &self,
        scope: &Scope,
        handoff: OperationId,
    ) -> Result<(InboxRow, crate::lifecycle::handoff::Receipt), StoreError> {
        validate_scope(scope)?;
        let (inbox, metadata) = {
            let records = self.lock()?;
            let record = &records.get(scope).ok_or(StoreError::Conflict)?.record;
            (record.pin_inbox(), Arc::clone(&record.handoff))
        };
        let receipt = metadata.completed_receipt(scope, handoff, inbox.control.state_revision)?;
        Ok((inbox.into_owned(), receipt))
    }

    async fn compare_exchange_inbox(
        &self,
        scope: &Scope,
        expected: RecordControl,
        inbox: &Partition,
        deadline: Option<WriteDeadline>,
    ) -> Result<bool, StoreError> {
        let control = validate_inbox_cas(scope, expected, inbox)?;
        let guards = WriteGuards::for_inbox(expected.inbox, control.inbox, deadline);
        let index = {
            let records = self.lock()?;
            let Some(index) = records.matching_index(scope, expected) else {
                return Ok(false);
            };
            guards.check_local(&self.clock, deadline)?;
            index
        };
        let inbox = Arc::new(InboxBody::from(inbox));
        let mut records = self.lock()?;
        if records.rows[index].record.control != expected {
            return Ok(false);
        }
        guards.check_local(&self.clock, deadline)?;
        let previous = records.replace_inbox(index, control, inbox);
        drop(records);
        drop(previous);
        Ok(true)
    }
}

/// Shared state/lease semantics implemented over atomic backend CAS.
#[derive(Clone)]
pub struct Repository {
    store: Arc<dyn Store>,
    clock: Clock,
    unacknowledged: Option<Arc<AtomicBool>>,
}

struct PendingCas<'a>(Option<&'a AtomicBool>);

impl Drop for PendingCas<'_> {
    fn drop(&mut self) {
        if let Some(unacknowledged) = self.0 {
            unacknowledged.store(true, Ordering::Relaxed);
        }
    }
}

/// One bounded read snapshot, projected without copying record payloads.
#[cfg(feature = "archive")]
// The in-memory batch is small and strictly bounded; avoid heap allocation.
#[allow(clippy::large_enum_variant)]
pub(crate) enum RecordBatch {
    Pinned([Option<PinnedRecord>; MAX_LOAD_BATCH]),
    Owned(Vec<Option<Record>>),
}

#[cfg(feature = "archive")]
impl RecordBatch {
    pub(crate) async fn read(store: &dyn Store, scopes: &[Scope]) -> Result<Self, StoreError> {
        if let Some(memory) = (store as &dyn Any).downcast_ref::<MemoryStore>() {
            return Ok(Self::Pinned(memory.pin_batch_with(scopes, Clone::clone)?));
        }
        let rows = store.load_batch(scopes).await?;
        if rows.len() != scopes.len() {
            return Err(StoreError::Corrupt(
                "store returned a mismatched record batch".into(),
            ));
        }
        Ok(Self::Owned(rows))
    }

    pub(crate) fn view(&self, index: usize) -> Option<RecordView<'_>> {
        match self {
            Self::Pinned(rows) => rows[index].as_ref().map(PinnedRecord::view),
            Self::Owned(rows) => rows[index].as_ref().map(Record::view),
        }
    }

    pub(crate) fn release(&mut self, index: usize) {
        match self {
            Self::Pinned(rows) => rows[index] = None,
            Self::Owned(rows) => rows[index] = None,
        }
    }
}

/// An optimistic record read that materializes an owned proposal only for a write.
#[allow(clippy::large_enum_variant)]
pub(crate) enum RecordProposal {
    Pinned(PinnedRecord),
    Owned(Record),
}

impl RecordProposal {
    pub(crate) fn view(&self) -> RecordView<'_> {
        match self {
            Self::Pinned(pinned) => pinned.view(),
            Self::Owned(record) => record.view(),
        }
    }

    fn control(&self) -> RecordControl {
        match self {
            Self::Pinned(pinned) => pinned.control,
            Self::Owned(record) => record.control(),
        }
    }

    pub(crate) fn to_mut(&mut self) -> &mut Record {
        if let Self::Pinned(_) = self {
            let proposal = std::mem::replace(self, Self::Owned(Record::default()));
            *self = Self::Owned(proposal.into_owned());
        }
        let Self::Owned(record) = self else {
            unreachable!("record was materialized");
        };
        record
    }

    fn into_owned(self) -> Record {
        match self {
            Self::Pinned(pinned) => pinned.into_owned(),
            Self::Owned(record) => record,
        }
    }

    pub(crate) fn into_state(self) -> State {
        match self {
            Self::Pinned(pinned) => Arc::unwrap_or_clone(pinned.state),
            Self::Owned(record) => record.state,
        }
    }

    /// Extract the inbox with the CAS evidence from that same snapshot.
    pub(crate) fn into_inbox(self) -> (RecordControl, Partition) {
        let control = self.control();
        let inbox = match self {
            Self::Pinned(pinned) => {
                Arc::unwrap_or_clone(pinned.inbox).into_partition(control.inbox)
            }
            Self::Owned(record) => record.inbox,
        };
        (control, inbox)
    }

    fn set_render_lease(&mut self, version: u64, lease: Lease) {
        match self {
            Self::Pinned(record) => {
                record.control.version = version;
                record.control.fence = lease.token.fence;
                record.control.lease = Some(lease);
            }
            Self::Owned(record) => {
                record.version = version;
                record.fence = lease.token.fence;
                record.lease = Some(lease);
            }
        }
    }
}

pub(crate) enum RecordChange<T> {
    ReadOnly(T),
    Write(T),
    Fenced(T, WriteDeadline),
}

#[derive(Clone, Copy)]
pub(crate) struct LeaseTiming<'a> {
    pub(crate) clock: &'a Clock,
    pub(crate) ttl: Duration,
}

impl LeaseTiming<'_> {
    fn sample(self) -> Result<(u64, u64), StoreError> {
        let (now_ms, deadline) = self.clock.now_and_deadline_after_wide(self.ttl);
        let expires_at_ms = u64::try_from(deadline)
            .ok()
            .filter(|expires| *expires > now_ms)
            .ok_or_else(|| StoreError::Invalid("invalid lease duration".into()))?;
        Ok((now_ms, expires_at_ms))
    }

    fn grant(self, owner: Uuid, fence: u64, current: Option<Lease>) -> Result<Lease, StoreError> {
        let (now_ms, expires_at_ms) = self.sample()?;
        if let Some(lease) = current
            && now_ms < lease.expires_at_ms
        {
            return Err(StoreError::Busy {
                until_ms: lease.expires_at_ms,
            });
        }
        let fence = fence
            .checked_add(1)
            .ok_or_else(|| StoreError::Invalid("lease fence overflow".into()))?;
        Ok(Lease {
            token: LeaseToken { owner, fence },
            expires_at_ms,
        })
    }
}

// Cancellation is observed before starting CAS, not while retaining its acknowledgement.
type PreWriteCancel<'a, E> = (&'a CancellationToken, fn() -> E);
// A caller's deadline can stop new reads and writes without shortening the
// storage budget for acknowledgement of an already dispatched CAS.
type PreWriteDeadline<E> = (Instant, fn() -> E);
type WriteBounds<'a, E> = (
    Option<StorageBudget>,
    Option<PreWriteCancel<'a, E>>,
    Option<PreWriteDeadline<E>>,
);
type RenderBounds<'a, E> = (
    Option<StorageBudget>,
    Option<PreWriteCancel<'a, E>>,
    Option<Instant>,
);

pub(crate) struct RenderInboxEffects<Check, Update> {
    pub(crate) fence: Option<crate::inbox::EventFence>,
    pub(crate) release: bool,
    /// Check the inbox and persisted generation from the same control version.
    pub(crate) inspect: Option<Check>,
    pub(crate) update: Option<Update>,
}

fn proposal_bounds<E: From<StoreError>>(
    (budget, stop, cutoff): RenderBounds<'_, E>,
) -> WriteBounds<'_, E> {
    (
        budget,
        stop,
        cutoff.map(|cutoff| (cutoff, (|| StoreError::ProposalExpired.into()) as fn() -> E)),
    )
}

fn check_write_start<E: From<StoreError>>(
    (budget, stop, start_by): WriteBounds<'_, E>,
) -> Result<(), E> {
    if let Some((cancel, cancelled)) = stop
        && cancel.is_cancelled()
    {
        return Err(cancelled());
    }
    if let Some((deadline, elapsed)) = start_by
        && budget.is_none_or(|budget| deadline <= budget.cutoff())
    {
        if Instant::now() >= deadline {
            return Err(elapsed());
        }
    } else if let Some(budget) = budget {
        budget.check()?;
    }
    Ok(())
}

async fn read_for_write<T, E: From<StoreError>>(
    (budget, stop, start_by): WriteBounds<'_, E>,
    read: impl Future<Output = Result<T, StoreError>>,
) -> Result<T, E> {
    let read = async {
        let result = match (budget, start_by) {
            (budget, Some((deadline, elapsed)))
                if budget.is_none_or(|budget| deadline <= budget.cutoff()) =>
            {
                before_deadline(deadline, read).await.ok_or_else(elapsed)?
            }
            (Some(budget), _) => budget.acknowledge(read).await,
            (None, _) => read.await,
        };
        result.map_err(E::from)
    };
    let value = if let Some((cancel, cancelled)) = stop {
        tokio::select! { biased;
            _ = cancel.cancelled() => return Err(cancelled()),
            result = read => result?,
        }
    } else {
        read.await?
    };
    check_write_start((budget, stop, start_by))?;
    Ok(value)
}

impl Repository {
    pub fn new(store: Arc<dyn Store>) -> Self {
        Self {
            store,
            clock: Clock::new(),
            unacknowledged: None,
        }
    }
    pub fn backend(&self) -> &Arc<dyn Store> {
        &self.store
    }

    pub(crate) fn monitor_write_acknowledgements(&mut self) {
        self.unacknowledged = Some(Arc::new(AtomicBool::new(false)));
    }

    // The coordinator checks after the admission barrier and task joins have
    // published all completed or dropped write futures.
    pub(crate) fn has_unacknowledged_writes(&self) -> bool {
        self.unacknowledged
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
    }

    // Arm only when the budget polls the CAS. Dropping this future after a
    // dispatch can lose the reply without stopping the backend write.
    pub(crate) async fn acknowledge_cas(
        &self,
        budget: Option<StorageBudget>,
        cas: impl Future<Output = Result<bool, StoreError>>,
    ) -> Result<bool, StoreError> {
        let write = async {
            let mut pending = PendingCas(self.unacknowledged.as_deref());
            let result = cas.await;
            if pending.0.is_some()
                && matches!(
                    result,
                    Ok(_)
                        | Err(StoreError::Conflict
                            | StoreError::RecordCapacity
                            | StoreError::LeaseLost
                            | StoreError::ProposalExpired
                            | StoreError::Busy { .. })
                )
            {
                pending.0 = None;
            }
            result
        };
        match budget {
            Some(budget) => budget.acknowledge(write).await,
            None => write.await,
        }
    }

    pub(crate) fn memory(&self) -> Option<&MemoryStore> {
        (self.store.as_ref() as &dyn Any).downcast_ref()
    }

    pub(crate) async fn complete_inbox_head(
        &self,
        scope: &Scope,
        fence: EventFence,
        clock: &Clock,
        budget: StorageBudget,
        retention: ReceiptRetention,
    ) -> Result<Option<(InboxControl, u64)>, StoreError> {
        if let Some(memory) = self.memory() {
            return memory.complete_inbox_head(scope, fence, clock, budget, retention);
        }
        #[cfg(feature = "redb")]
        if let Some(redb) = (self.store.as_ref() as &dyn Any).downcast_ref::<RedbStore>() {
            return self
                .complete_native_inbox(
                    budget,
                    move || redb.prepare_completion(scope, fence, clock, budget, retention),
                    move |plan| redb.commit_completion(plan),
                )
                .await;
        }
        #[cfg(feature = "postgres")]
        if let Some(postgres) = (self.store.as_ref() as &dyn Any).downcast_ref::<PostgresStore>() {
            // Pin the I/O phases separately so the worker and the retry
            // loop don't carry the drivers' debug-build futures by value.
            return self
                .complete_native_inbox(
                    budget,
                    move || {
                        Box::pin(
                            postgres.prepare_completion(scope, fence, clock, budget, retention),
                        )
                    },
                    move |plan| Box::pin(postgres.commit_completion(plan)),
                )
                .await;
        }
        #[cfg(feature = "redis")]
        if let Some(redis) = (self.store.as_ref() as &dyn Any).downcast_ref::<RedisStore>() {
            return self
                .complete_native_inbox(
                    budget,
                    move || {
                        Box::pin(redis.prepare_completion(scope, fence, clock, budget, retention))
                    },
                    move |plan| Box::pin(redis.commit_completion(plan)),
                )
                .await;
        }
        Ok(None)
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    async fn complete_native_inbox<P, R, W>(
        &self,
        budget: StorageBudget,
        prepare: impl Fn() -> R + Send,
        commit: impl Fn(P) -> W + Send,
    ) -> Result<Option<(InboxControl, u64)>, StoreError>
    where
        P: Send,
        R: Future<Output = Result<((InboxControl, u64), P), StoreError>> + Send,
        W: Future<Output = Result<bool, StoreError>> + Send,
    {
        for _ in 0..64 {
            // A changed multi-page read is a definite conflict too.
            match prepare().await {
                Ok((result, plan)) => {
                    budget.check()?;
                    if self.acknowledge_cas(Some(budget), commit(plan)).await? {
                        return Ok(Some(result));
                    }
                }
                Err(StoreError::Conflict) => budget.check()?,
                Err(error) => return Err(error),
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict)
    }

    pub(crate) async fn load_record_proposal(
        &self,
        scope: &Scope,
        memory: Option<&MemoryStore>,
    ) -> Result<Option<RecordProposal>, StoreError> {
        if let Some(memory) = memory {
            return Ok(memory.pin(scope)?.map(RecordProposal::Pinned));
        }
        Ok(self.store.load(scope).await?.map(RecordProposal::Owned))
    }

    pub(crate) async fn load_inbox_proposal(
        &self,
        scope: &Scope,
    ) -> Result<Option<InboxProposal>, StoreError> {
        if let Some(memory) = self.memory() {
            return Ok(memory.pin_inbox(scope)?.map(InboxProposal::Pinned));
        }
        let mut rows = self.store.load_inboxes(std::slice::from_ref(scope)).await?;
        if rows.len() != 1 {
            return Err(StoreError::Corrupt(
                "store returned a mismatched inbox batch".into(),
            ));
        }
        Ok(rows
            .pop()
            .expect("one inbox slot")
            .map(InboxProposal::Owned))
    }

    /// Preserve the proposal on a definite miss so callers can recover moved input.
    pub(crate) async fn write_inbox(
        &self,
        scope: &Scope,
        expected: RecordControl,
        next: &mut Partition,
        deadline: Option<WriteDeadline>,
        budget: StorageBudget,
    ) -> Result<bool, StoreError> {
        self.acknowledge_cas(Some(budget), async {
            if let Some(memory) = self.memory() {
                return memory.compare_exchange_inbox_mut(scope, expected, next, deadline);
            }
            self.store
                .compare_exchange_inbox(scope, expected, next, deadline)
                .await
        })
        .await
    }

    /// Project outside the backend lock. An outer `None` in `known` forces a
    /// read; `Some(None)` means the last check didn't find a record.
    pub(crate) async fn read_projected<T>(
        &self,
        scope: &Scope,
        known: Option<Option<u64>>,
        project: impl FnOnce(Option<RecordView<'_>>) -> T,
    ) -> Result<Option<T>, StoreError> {
        let memory = self.memory();
        if let Some(known) = known {
            if let Some(memory) = memory {
                return Ok(match memory.pin_if_changed(scope, known)? {
                    RecordUpdate::Unchanged => None,
                    RecordUpdate::Changed(row) => {
                        Some(project(row.as_ref().map(PinnedRecord::view)))
                    }
                });
            }
            return Ok(match self.store.load_if_changed(scope, known).await? {
                RecordUpdate::Unchanged => None,
                RecordUpdate::Changed(row) => Some(project(row.as_ref().map(Record::view))),
            });
        }
        let record = self.load_record_proposal(scope, memory).await?;
        Ok(Some(project(record.as_ref().map(RecordProposal::view))))
    }

    pub(crate) async fn read_state_projected<T>(
        &self,
        scope: &Scope,
        project: impl FnOnce(Option<(RecordControl, Cow<'_, State>)>) -> T,
    ) -> Result<T, StoreError> {
        if let Some(memory) = self.memory() {
            let pinned = memory.pin_state(scope)?;
            return Ok(project(pinned.as_ref().map(|(control, state)| {
                (*control, Cow::Borrowed(state.as_ref()))
            })));
        }
        Ok(project(
            self.store
                .load_state(scope)
                .await?
                .map(|row| (row.control, Cow::Owned(row.state))),
        ))
    }

    pub async fn load(&self, scope: &Scope) -> Result<(u64, State), StoreError> {
        Ok(self.store.load_state(scope).await?.map_or_else(
            || (0, State::default()),
            |row| (row.control.state_revision, row.state),
        ))
    }

    pub async fn load_snapshot(&self, scope: &Scope) -> Result<ScopeSnapshot, StoreError> {
        let loaded = self.load_record_proposal(scope, self.memory()).await?;
        Ok(ScopeSnapshot {
            scope: scope.clone(),
            backend: self.store.clone(),
            existed: loaded.is_some(),
            record: loaded.unwrap_or_else(|| RecordProposal::Owned(Record::default())),
        })
    }

    pub async fn load_typed<T: DeserializeOwned>(
        &self,
        scope: &Scope,
        key: &str,
    ) -> Result<(ScopeSnapshot, Option<T>), DataError> {
        if !valid_data_key(key) {
            return Err(DataError::InvalidKey);
        }
        let snapshot = self.load_snapshot(scope).await?;
        let value = snapshot.get(key)?;
        Ok((snapshot, value))
    }

    pub(crate) fn take_snapshot(
        &self,
        snapshot: ScopeSnapshot,
        expected_revision: Option<u64>,
    ) -> Result<(Scope, ClaimSnapshot), StoreError> {
        if !Arc::ptr_eq(&self.store, &snapshot.backend) {
            return Err(StoreError::Invalid(
                "snapshot belongs to a different backend".into(),
            ));
        }
        let replay_only = expected_revision.is_some_and(|revision| revision != snapshot.revision());
        Ok((
            snapshot.scope,
            ClaimSnapshot {
                existed: snapshot.existed,
                replay_only,
                record: snapshot.record,
            },
        ))
    }

    /// Read-only decisions linearize at the projected read and never attempt a CAS.
    pub(crate) async fn decide_state<T>(
        &self,
        scope: &Scope,
        mut decide: impl FnMut(&mut State) -> Result<RecordChange<T>, StoreError>,
    ) -> Result<T, StoreError> {
        self.transact_state(scope, None, (None, None, None), |row| {
            decide(&mut row.state)
        })
        .await
        .map(|(value, _)| value)
    }

    pub(crate) async fn transact_state_before<T, E: From<StoreError>>(
        &self,
        scope: &Scope,
        prepared: Option<StateRow>,
        budget: StorageBudget,
        stop: Option<PreWriteCancel<'_, E>>,
        decide: impl FnMut(&mut StateRow) -> Result<RecordChange<T>, E>,
    ) -> Result<(T, StateRow), E> {
        self.transact_state(scope, prepared, (Some(budget), stop, None), decide)
            .await
    }

    async fn transact_state<T, E: From<StoreError>>(
        &self,
        scope: &Scope,
        mut prepared: Option<StateRow>,
        bounds: WriteBounds<'_, E>,
        mut decide: impl FnMut(&mut StateRow) -> Result<RecordChange<T>, E>,
    ) -> Result<(T, StateRow), E> {
        for _ in 0..64 {
            check_write_start(bounds)?;
            let candidate = prepared.take();
            let speculative = candidate.is_some();
            let current = match candidate {
                Some(row) => Some(row),
                None => read_for_write(bounds, self.store.load_state(scope)).await?,
            };
            let expected = current.as_ref().map(|row| row.control);
            let mut next = current.unwrap_or_default();
            let (value, deadline) = match decide(&mut next) {
                Err(_) | Ok(RecordChange::ReadOnly(_)) if speculative => continue,
                Ok(RecordChange::ReadOnly(value)) => {
                    check_write_start(bounds)?;
                    return Ok((value, next));
                }
                Ok(RecordChange::Write(value)) => (value, None),
                Ok(RecordChange::Fenced(value, deadline)) => (value, Some(deadline)),
                Err(error) => return Err(error),
            };
            next.control.version = match expected {
                Some(expected) => expected
                    .version
                    .checked_add(1)
                    .ok_or_else(|| StoreError::Invalid("version overflow".into()))?,
                None => 0,
            };
            check_write_start(bounds)?;
            let cas = write_state(self.store.as_ref(), scope, expected, &mut next, deadline);
            let written = match bounds.0 {
                Some(budget) => budget.acknowledge::<_, StoreError>(cas).await?,
                None => cas.await?,
            };
            if written {
                return Ok((value, next));
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }

    /// Move owned input into a bounded proposal and recover it only on a definite CAS miss.
    /// In-memory reads stay borrowed until the proposal actually needs to mutate them.
    pub(crate) async fn decide_owned_before<T, C, E: From<StoreError>>(
        &self,
        scope: &Scope,
        mut context: C,
        budget: StorageBudget,
        stop: Option<PreWriteCancel<'_, E>>,
        mut decide: impl FnMut(&mut RecordProposal, &mut C) -> Result<RecordChange<T>, StoreError>,
        mut recover: impl FnMut(Record, &mut C),
    ) -> Result<T, E> {
        let bounds = (Some(budget), stop, None);
        let memory = self.memory();
        for _ in 0..64 {
            check_write_start(bounds)?;
            let old = read_for_write(bounds, self.load_record_proposal(scope, memory)).await?;
            let expected = old.as_ref().map(RecordProposal::control);
            let mut next = old.unwrap_or_else(|| RecordProposal::Owned(Record::default()));
            let (result, deadline) = match decide(&mut next, &mut context)? {
                RecordChange::ReadOnly(value) => {
                    check_write_start(bounds)?;
                    return Ok(value);
                }
                RecordChange::Write(value) => (value, None),
                RecordChange::Fenced(value, deadline) => (value, Some(deadline)),
            };
            let mut next = next.into_owned();
            next.version = expected
                .map(|control| advance_version(control.version))
                .transpose()?
                .unwrap_or(0);
            check_write_start(bounds)?;
            let mut next = Cow::Owned(next);
            let cas = async {
                if let Some(memory) = memory {
                    memory.compare_exchange_record(scope, expected, &mut next, deadline)
                } else {
                    self.store
                        .compare_exchange(scope, expected, &next, deadline)
                        .await
                }
            };
            // After starting the CAS, preserve an acknowledgement even if
            // cancelled; a pending backend write may still commit.
            match self.acknowledge_cas(bounds.0, cas).await {
                Ok(true) => return Ok(result),
                Ok(false) | Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
            // Move any caller-owned part out before reloading the record.
            recover(next.into_owned(), &mut context);
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }

    /// Acquire a render lease for `ttl`. An expired acknowledgement does not
    /// grant authority, even if the lease was committed earlier.
    pub async fn claim(
        &self,
        scope: &Scope,
        owner: Uuid,
        ttl: Duration,
    ) -> Result<LeaseToken, StoreError> {
        let timing = LeaseTiming {
            clock: &self.clock,
            ttl,
        };
        timing.sample()?;
        for _ in 0..64 {
            let expected = self.store.load_control(scope).await?;
            let current = expected.unwrap_or_default();
            current.require_available()?;
            let lease = timing.grant(owner, current.fence, current.lease)?;
            if self
                .commit_render_claim::<StoreError>(scope, expected, lease, (None, None, None))
                .await?
                .is_some()
            {
                if timing.clock.now() >= lease.expires_at_ms {
                    return Err(StoreError::LeaseLost);
                }
                return Ok(lease.token);
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict)
    }

    /// Acquire a lease and return the state and revision that were claimed.
    /// Use this instead of a separate load when working under the lease.
    pub async fn claim_with_state(
        &self,
        scope: &Scope,
        owner: Uuid,
        ttl: Duration,
    ) -> Result<ClaimedState, StoreError> {
        let (token, record) = self
            .claim_state_using::<StoreError>(
                scope,
                owner,
                LeaseTiming {
                    clock: &self.clock,
                    ttl,
                },
                (None, None, None),
            )
            .await?;
        Ok(ClaimedState {
            token,
            revision: record.control.state_revision,
            state: record.state,
        })
    }

    pub(crate) async fn claim_state_using<E: From<StoreError>>(
        &self,
        scope: &Scope,
        owner: Uuid,
        timing: LeaseTiming<'_>,
        bounds: WriteBounds<'_, E>,
    ) -> Result<(LeaseToken, StateRow), E> {
        match self
            .claim_state_when(scope, owner, timing, bounds, |_| Ok(true))
            .await?
        {
            ControlFlow::Continue(claimed) => Ok(claimed),
            ControlFlow::Break(_) => unreachable!("unconditional claim cannot be skipped"),
        }
    }

    // Test eligibility against the exact snapshot used for the lease CAS.
    // A negative decision is read-only; a CAS miss re-evaluates eligibility.
    pub(crate) async fn claim_state_when<E: From<StoreError>>(
        &self,
        scope: &Scope,
        owner: Uuid,
        timing: LeaseTiming<'_>,
        bounds: WriteBounds<'_, E>,
        should_claim: impl Fn(Option<&State>) -> Result<bool, E>,
    ) -> Result<ControlFlow<StateRow, (LeaseToken, StateRow)>, E> {
        timing.sample()?;
        let memory = self.memory();
        for _ in 0..64 {
            check_write_start(bounds)?;
            let pinned;
            let loaded = if let Some(memory) = memory {
                pinned = read_for_write(bounds, async { memory.pin_state(scope) }).await?;
                pinned
                    .as_ref()
                    .map(|(control, state)| (*control, Cow::Borrowed(state.as_ref())))
            } else {
                read_for_write(bounds, self.store.load_state(scope))
                    .await?
                    .map(|row| (row.control, Cow::Owned(row.state)))
            };
            let expected = loaded.as_ref().map(|(control, _)| *control);
            let current = expected.unwrap_or_default();
            let state = |loaded: Option<(RecordControl, Cow<'_, State>)>| {
                loaded
                    .map(|(_, state)| state.into_owned())
                    .unwrap_or_default()
            };
            if !should_claim(loaded.as_ref().map(|(_, state)| state.as_ref()))? {
                check_write_start(bounds)?;
                return Ok(ControlFlow::Break(StateRow {
                    control: current,
                    state: state(loaded),
                }));
            }
            current.require_available()?;
            let lease = timing.grant(owner, current.fence, current.lease)?;
            if let Some(control) = self
                .commit_render_claim(scope, expected, lease, bounds)
                .await?
            {
                control.require_lease(lease.token, timing.clock.now())?;
                return Ok(ControlFlow::Continue((
                    lease.token,
                    StateRow {
                        control,
                        state: state(loaded),
                    },
                )));
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }

    async fn commit_render_claim<E: From<StoreError>>(
        &self,
        scope: &Scope,
        expected: Option<RecordControl>,
        lease: Lease,
        bounds: WriteBounds<'_, E>,
    ) -> Result<Option<RecordControl>, E> {
        let mut next = expected.unwrap_or_default();
        if expected.is_some() {
            next.version = next
                .version
                .checked_add(1)
                .ok_or_else(|| StoreError::Invalid("version overflow".into()))?;
        }
        next.fence = lease.token.fence;
        next.lease = Some(lease);
        check_write_start(bounds)?;
        let write = async {
            if let Some(expected) = expected {
                self.store
                    .compare_exchange_lease(scope, expected, next, None)
                    .await
            } else {
                let record = Record {
                    fence: next.fence,
                    lease: next.lease,
                    ..Record::default()
                };
                self.store
                    .compare_exchange(scope, None, &record, None)
                    .await
            }
        };
        let written = self.acknowledge_cas(bounds.0, write).await?;
        Ok(written.then_some(next))
    }

    pub(crate) async fn claim_record_using<E: From<StoreError>>(
        &self,
        scope: &Scope,
        owner: Uuid,
        timing: LeaseTiming<'_>,
        mut initial: Option<ClaimSnapshot>,
        event: Option<&crate::event::EventId>,
        (budget, stop): (StorageBudget, PreWriteCancel<'_, E>),
    ) -> Result<(Lease, RecordProposal), E> {
        timing.sample()?;
        let revision = initial
            .as_ref()
            .map(|snapshot| snapshot.record.view().state_revision);
        let replay_only = initial
            .as_ref()
            .is_some_and(|snapshot| snapshot.replay_only);
        let bounds = (Some(budget), Some(stop), None);
        let memory = self.memory();
        for _ in 0..64 {
            check_write_start(bounds)?;
            let candidate = initial.take();
            let speculative = candidate.is_some();
            let (expected, mut record) = match candidate {
                Some(snapshot) => (
                    snapshot.existed.then(|| snapshot.record.control()),
                    snapshot.record,
                ),
                None => {
                    let current =
                        read_for_write(bounds, self.load_record_proposal(scope, memory)).await?;
                    let expected = current.as_ref().map(RecordProposal::control);
                    (
                        expected,
                        current.unwrap_or_else(|| RecordProposal::Owned(Record::default())),
                    )
                }
            };
            let grant = || {
                let view = record.view();
                view.handoff.require_available(scope)?;
                let lease = timing.grant(owner, view.fence, view.lease)?;
                if (replay_only || revision.is_some_and(|revision| view.state_revision != revision))
                    && !event.is_some_and(|id| view.state.applied_events.contains(id))
                {
                    return Err(StoreError::Conflict);
                }
                Ok(lease)
            };
            let lease = match grant() {
                // A stale snapshot cannot establish a rejection, including
                // the absence of a receipt committed since it was loaded.
                Err(_) if speculative => continue,
                result => result?,
            };
            if let Some(control) = self
                .commit_render_claim(scope, expected, lease, bounds)
                .await?
            {
                control.require_lease(lease.token, timing.clock.now())?;
                record.set_render_lease(control.version, lease);
                return Ok((lease, record));
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }

    /// Extend a live lease with this token without shortening an existing expiry.
    /// An equal or earlier valid proposal leaves the record version unchanged.
    pub async fn renew(
        &self,
        scope: &Scope,
        token: LeaseToken,
        ttl: Duration,
    ) -> Result<(), StoreError> {
        if ttl.is_zero() {
            return Err(StoreError::Invalid("invalid lease duration".into()));
        }
        self.renew_with(
            scope,
            token,
            LeaseTiming {
                clock: &self.clock,
                ttl,
            },
            None,
        )
        .await
        .map(|_| ())
    }

    pub(crate) async fn update_lease<T>(
        &self,
        scope: &Scope,
        budget: Option<StorageBudget>,
        mut decide: impl FnMut(&mut RecordControl) -> Result<RecordChange<T>, StoreError>,
    ) -> Result<T, StoreError> {
        for _ in 0..64 {
            let read = self.store.load_control(scope);
            let expected = match budget {
                Some(budget) => budget.wait(read).await,
                None => read.await,
            }?
            .ok_or(StoreError::LeaseLost)?;
            let mut next = expected;
            let (value, deadline) = match decide(&mut next)? {
                RecordChange::ReadOnly(value) => {
                    if let Some(budget) = budget {
                        budget.check()?;
                    }
                    return Ok(value);
                }
                RecordChange::Write(value) => (value, None),
                RecordChange::Fenced(value, deadline) => (value, Some(deadline)),
            };
            next.version = expected
                .version
                .checked_add(1)
                .ok_or_else(|| StoreError::Invalid("version overflow".into()))?;
            if let Some(budget) = budget {
                budget.check()?;
            }
            let cas = self
                .store
                .compare_exchange_lease(scope, expected, next, deadline);
            let written = self.acknowledge_cas(budget, cas).await?;
            if written {
                return Ok(value);
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict)
    }

    async fn renew_with(
        &self,
        scope: &Scope,
        token: LeaseToken,
        timing: LeaseTiming<'_>,
        budget: Option<StorageBudget>,
    ) -> Result<u64, StoreError> {
        let expires = self
            .update_lease(scope, budget, |control| {
                if control.frozen {
                    return Err(StoreError::ScopeHandoff);
                }
                let (now_ms, expiry) = timing.sample()?;
                let lease = control.require_lease(token, now_ms)?;
                if expiry <= lease.expires_at_ms {
                    return Ok(RecordChange::ReadOnly(lease.expires_at_ms));
                }
                control.lease = Some(Lease {
                    expires_at_ms: expiry,
                    ..lease
                });
                Ok(RecordChange::Fenced(
                    expiry,
                    WriteDeadline::from_clock(timing.clock, lease.expires_at_ms)?,
                ))
            })
            .await?;
        if let Some(budget) = budget {
            budget.check()?;
        }
        if timing.clock.now() >= expires {
            return Err(StoreError::LeaseLost);
        }
        Ok(expires)
    }

    /// Renew from the persisted expiry, not from the time a store reply arrived.
    /// An incomplete renewal cannot keep a worker alive beyond its known lease.
    pub(crate) async fn maintain_lease(
        &self,
        scope: &Scope,
        mut lease: Lease,
        clock: &Clock,
        ttl: Duration,
        io_timeout: Duration,
        stop: &CancellationToken,
    ) -> Result<(), StoreError> {
        let timing = LeaseTiming { clock, ttl };
        let reserve = ttl - ttl / 3;
        let maintain = async {
            loop {
                let expiry = clock.instant_at_ms(lease.expires_at_ms).ok_or_else(|| {
                    StoreError::Invalid("lease expiry exceeds timer range".into())
                })?;
                if let Some(renew_at) = expiry.checked_sub(reserve)
                    && renew_at > Instant::now()
                {
                    sleep_until(renew_at).await;
                }
                let now = Instant::now();
                if now >= expiry {
                    return Err(StoreError::LeaseLost);
                }
                let cutoff = now
                    .checked_add(io_timeout)
                    .map_or(expiry, |io| io.min(expiry));
                let budget = StorageBudget {
                    cutoff,
                    elapsed: if cutoff == expiry {
                        BudgetElapsed::LeaseLost
                    } else {
                        BudgetElapsed::Unavailable("lease renewal timed out")
                    },
                };
                lease.expires_at_ms = self
                    .renew_with(scope, lease.token, timing, Some(budget))
                    .await?;
            }
        };
        tokio::select! {
            biased;
            _ = stop.cancelled() => Ok(()),
            result = maintain => result,
        }
    }

    /// Commit owned application state under the current lease and revision,
    /// returning the new revision and the committed state after acknowledgment.
    pub async fn save(
        &self,
        scope: &Scope,
        token: LeaseToken,
        expected_revision: u64,
        state: State,
    ) -> Result<(u64, State), StoreError> {
        self.save_controlled_state::<StoreError>(
            scope,
            (token, expected_revision),
            state,
            &self.clock,
            (None, false),
            (None, None, None),
        )
        .await
        .map(|(revision, _, state)| (revision, state))
    }

    pub(crate) async fn save_checkpoint(
        &self,
        scope: &Scope,
        (token, expected_revision): (LeaseToken, u64),
        state: State,
        clock: &Clock,
        budget: Option<StorageBudget>,
    ) -> Result<(u64, State), StoreError> {
        self.save_controlled_state::<StoreError>(
            scope,
            (token, expected_revision),
            state,
            clock,
            (None, false),
            (budget, None, None),
        )
        .await
        .map(|(revision, _, state)| (revision, state))
    }

    async fn save_controlled_state<E: From<StoreError>>(
        &self,
        scope: &Scope,
        authority: (LeaseToken, u64),
        state: State,
        clock: &Clock,
        (fence, release): (Option<crate::inbox::EventFence>, bool),
        bounds: WriteBounds<'_, E>,
    ) -> Result<(u64, WriteDeadline, State), E> {
        let mut next = StateRow {
            control: RecordControl::default(),
            state,
        };
        for _ in 0..64 {
            check_write_start(bounds)?;
            let expected = read_for_write(bounds, self.store.load_control(scope))
                .await?
                .ok_or(StoreError::LeaseLost)?;
            let (control, expires) =
                expected.render_update(authority, fence, release, clock.now())?;
            next.control = control;
            check_write_start(bounds)?;
            let deadline =
                WriteDeadline::for_proposal(clock, expires, bounds.2.map(|(cutoff, _)| cutoff))?;
            let cas =
                self.store
                    .compare_exchange_state(scope, expected, &next, None, Some(deadline));
            let written = self.acknowledge_cas(bounds.0, cas).await?;
            if written {
                return Ok((next.control.state_revision, deadline, next.state));
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }

    /// Commit a render whose inbox authority is entirely in its control row.
    pub(crate) async fn save_render_state<E: From<StoreError>>(
        &self,
        scope: &Scope,
        authority: (LeaseToken, u64),
        state: State,
        clock: &Clock,
        (fence, release): (Option<crate::inbox::EventFence>, bool),
        bounds: RenderBounds<'_, E>,
    ) -> Result<(u64, State), E> {
        self.save_controlled_state(
            scope,
            authority,
            state,
            clock,
            (fence, release),
            proposal_bounds(bounds),
        )
        .await
        .map(|(revision, _, state)| (revision, state))
    }

    /// Commit render and inbox effects against exactly the same observed version.
    pub(crate) async fn save_render_inbox<E: From<StoreError>>(
        &self,
        scope: &Scope,
        authority: (LeaseToken, u64),
        state: State,
        clock: &Clock,
        effects: RenderInboxEffects<
            impl Fn(InboxView<'_>, u64) -> Result<(), StoreError>,
            impl Fn(&mut Partition) -> Result<(), StoreError>,
        >,
        bounds: RenderBounds<'_, E>,
    ) -> Result<(u64, State), E> {
        let cutoff = bounds.2;
        let bounds = proposal_bounds(bounds);
        let mut row = StateRow {
            control: RecordControl::default(),
            state,
        };
        let memory = self.memory();
        for _ in 0..64 {
            check_write_start(bounds)?;
            let inbox = read_for_write(bounds, self.load_inbox_proposal(scope))
                .await?
                .ok_or(StoreError::LeaseLost)?;
            let expected = inbox.control();
            let (next, expires) =
                expected.render_update(authority, effects.fence, effects.release, clock.now())?;
            if let Some(inspect) = &effects.inspect {
                inspect(inbox.view(), expected.generation)?;
            }
            let updated = if let Some(update) = &effects.update {
                let mut partition = inbox.into_partition();
                update(&mut partition)?;
                Some(partition)
            } else {
                None
            };
            check_write_start(bounds)?;
            let deadline = WriteDeadline::for_proposal(clock, expires, cutoff)?;
            row.control = next;
            let cas = async {
                if let Some(memory) = memory {
                    return memory.compare_exchange_state_with(
                        scope,
                        expected,
                        &row,
                        updated.map(Cow::Owned),
                        Some(deadline),
                    );
                }
                self.store
                    .compare_exchange_state(scope, expected, &row, updated.as_ref(), Some(deadline))
                    .await
            };
            let written = self.acknowledge_cas(bounds.0, cas).await?;
            if written {
                return Ok((next.state_revision, row.state));
            }
            tokio::task::yield_now().await;
        }
        Err(StoreError::Conflict.into())
    }

    /// Save a polling checkpoint under its current render lease and revision.
    #[cfg(feature = "bot-api")]
    pub(crate) async fn save_polling_checkpoint(
        &self,
        scope: &Scope,
        token: LeaseToken,
        expected_revision: u64,
        checkpoint: PollingCheckpoint,
        clock: &Clock,
        budget: StorageBudget,
    ) -> Result<u64, StoreError> {
        let (revision, _) = self
            .transact_state_before::<_, StoreError>(scope, None, budget, None, |row| {
                row.control.require_available()?;
                let lease = row.control.require_lease(token, clock.now())?;
                let deadline = WriteDeadline::from_clock(clock, lease.expires_at_ms)?;
                if row.control.state_revision != expected_revision {
                    return Err(StoreError::Conflict);
                }
                let revision = expected_revision
                    .checked_add(1)
                    .ok_or_else(|| StoreError::Invalid("state revision overflow".into()))?;
                row.control.state_revision = revision;
                row.state.polling = Some(checkpoint.clone());
                Ok(RecordChange::Fenced(revision, deadline))
            })
            .await?;
        // A late acknowledgement may have saved the checkpoint, but it
        // cannot authorize the caller to advance to the next input.
        budget.check()?;
        Ok(revision)
    }

    /// Recheck any required inbox claim in the CAS that marks work in flight.
    /// If acknowledgement outlasts a lease observed by that CAS, confirm its
    /// renewal and the saved revision before starting the external request.
    /// An acknowledged mark is returned even when it cannot authorize
    /// dispatch, so the caller can restore work that was never polled.
    pub(crate) async fn save_for_dispatch<E: From<StoreError>>(
        &self,
        scope: &Scope,
        authority: (LeaseToken, u64),
        state: State,
        event_fence: Option<crate::inbox::EventFence>,
        clock: &Clock,
        (budget, stop): (StorageBudget, PreWriteCancel<'_, E>),
    ) -> Result<(u64, State, Result<Instant, E>), E> {
        let (revision, deadline, state) = self
            .save_controlled_state(
                scope,
                authority,
                state,
                clock,
                (event_fence, false),
                (Some(budget), Some(stop), None),
            )
            .await?;
        let authorization = async {
            let bounds = (Some(budget), Some(stop), None);
            check_write_start(bounds)?;
            if Instant::now() < deadline.local {
                return Ok(deadline.local);
            }
            let expires = read_for_write(bounds, async {
                let current = self
                    .store
                    .load_control(scope)
                    .await?
                    .ok_or(StoreError::LeaseLost)?;
                current.require_available()?;
                let now = clock.now();
                let lease = current.require_lease(authority.0, now)?;
                if current.state_revision != revision || current.generation != state.generation {
                    return Err(StoreError::Conflict);
                }
                Ok(if let Some(fence) = event_fence {
                    lease
                        .expires_at_ms
                        .min(current.inbox.authorize(fence, now)?.expires_at_ms)
                } else {
                    lease.expires_at_ms
                })
            })
            .await?;
            clock.instant_at_ms(expires).ok_or_else(|| {
                StoreError::Invalid("dispatch lease expiry exceeds timer range".into()).into()
            })
        }
        .await;
        Ok((revision, state, authorization))
    }

    /// Record evidence from an acknowledged dispatch under the exact token
    /// and journal revision. Expiry does not authorize any new effect.
    /// A terminal settlement can release the lease in the same write.
    pub(crate) async fn settle_dispatch(
        &self,
        scope: &Scope,
        (token, revision): (LeaseToken, u64),
        budget: StorageBudget,
        mut release: Option<&Clock>,
        mut settle: impl FnMut(&mut State) -> Result<(), StoreError>,
    ) -> Result<StateRow, StoreError> {
        loop {
            let result = self
                .transact_state_before(scope, None, budget, None, |row| {
                    let control = &mut row.control;
                    control.require_available()?;
                    let lease = control
                        .lease
                        .filter(|lease| lease.token == token)
                        .ok_or(StoreError::LeaseLost)?;
                    if control.state_revision != revision {
                        return Err(StoreError::Conflict);
                    }
                    let deadline = release
                        .filter(|clock| clock.now() < lease.expires_at_ms)
                        .map(|clock| WriteDeadline::from_clock(clock, lease.expires_at_ms))
                        .transpose()?;
                    settle(&mut row.state)?;
                    control.state_revision = revision
                        .checked_add(1)
                        .ok_or_else(|| StoreError::Invalid("state revision overflow".into()))?;
                    if release.is_some() {
                        control.lease = None;
                    }
                    Ok(match deadline {
                        Some(deadline) => RecordChange::Fenced((), deadline),
                        None => RecordChange::Write(()),
                    })
                })
                .await;
            match result {
                Err(StoreError::LeaseLost | StoreError::Busy { .. })
                    if release.take().is_some() =>
                {
                    // The lease boundary may have moved while a matched write
                    // waited for storage. Record evidence without releasing
                    // it, but still require the same token and revision.
                }
                result => return result.map(|((), row)| row),
            }
        }
    }

    pub async fn release(&self, scope: &Scope, token: LeaseToken) -> Result<(), StoreError> {
        self.release_with(scope, token, None).await
    }

    pub(crate) async fn release_with(
        &self,
        scope: &Scope,
        token: LeaseToken,
        budget: Option<StorageBudget>,
    ) -> Result<(), StoreError> {
        self.update_lease(scope, budget, |control| {
            if control.lease.is_none_or(|lease| lease.token != token) {
                return Err(StoreError::LeaseLost);
            }
            control.lease = None;
            Ok(RecordChange::Write(()))
        })
        .await
    }
}

#[cfg(test)]
fn test_claim_budget() -> StorageBudget {
    StorageBudget::new(Duration::from_secs(10), "test claim read timed out").unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::{Envelope, Event, EventId};

    fn internal_event(scope: &Scope, id: &str) -> Envelope {
        Envelope {
            id: EventId(id.into()),
            scope: scope.clone(),
            actor: None,
            actor_language_code: None,
            received_at_ms: 0,
            event: Event::Internal {
                name: id.into(),
                payload: serde_json::Value::Null.into(),
            },
            message_metadata: None,
            raw: None,
        }
    }

    #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
    #[tokio::test(start_paused = true)]
    async fn a_completion_snapshot_that_crosses_expiry_can_observe_a_renewal() {
        let store = Arc::new(MemoryStore::default());
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        let scope = Scope::private(BotId(1), UserId(2));
        inbox.ingest(internal_event(&scope, "head")).await.unwrap();
        let ttl = Duration::from_secs(2);
        let fence = inbox.claim(&scope, ttl).await.unwrap().unwrap();
        let clock = Clock::new();
        let read_started = clock.now();
        let stale = store.load_control(&scope).await.unwrap().unwrap().inbox;
        let expires = stale.lease.unwrap().expires_at_ms;
        inbox.renew(&fence, ttl * 2).await.unwrap();
        let old_cutoff = clock.instant_at_ms(expires).unwrap();
        tokio::time::advance(old_cutoff - Instant::now()).await;

        assert!(matches!(
            stale.completion_deadline(fence.fence(), read_started, &clock),
            Err(StoreError::Conflict)
        ));
        assert!(matches!(
            stale.completion_deadline(fence.fence(), expires, &clock),
            Err(StoreError::LeaseLost)
        ));
        let mut wrong_head = fence.fence();
        wrong_head.sequence += 1;
        assert!(matches!(
            stale.completion_deadline(wrong_head, read_started, &clock),
            Err(StoreError::LeaseLost)
        ));

        let renewed = store.load_control(&scope).await.unwrap().unwrap().inbox;
        let (deadline, now) = renewed
            .completion_deadline(fence.fence(), clock.now(), &clock)
            .unwrap();
        assert!(now >= expires && now < deadline.expires_at_ms());
        assert_eq!(
            deadline.expires_at_ms(),
            renewed.lease.unwrap().expires_at_ms
        );
        inbox.complete(&fence).await.unwrap();
        let settled = inbox.inspect(&scope).await.unwrap();
        assert_eq!(settled.receipts.back().unwrap().id.0, "head");
        assert!(settled.queue.is_empty() && settled.lease.is_none());
    }

    async fn inbox_protocol(open: impl AsyncFn() -> Arc<dyn Store>) {
        use crate::inbox::{Admission, HeldResolution, Inbox, ReceiptOutcome};
        use crate::scheduler::{JobId, Schedule, Scheduler, Status};

        let a = Scope::private(BotId(93), UserId(1));
        let b = Scope::private(BotId(93), UserId(2));
        let store = open().await;
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let mut seed = Record::default();
        // A native index must not use signed integers or rounded floating
        // scores for unsigned sequence order.
        let first = i64::MAX as u64 - 1;
        seed.inbox.next_sequence = first;
        assert!(store.compare_exchange(&a, None, &seed, None).await.unwrap());
        for (scope, id) in [(&a, "first"), (&a, "second"), (&a, "third")] {
            assert_eq!(
                inbox.ingest(internal_event(scope, id)).await.unwrap(),
                Admission::Accepted
            );
        }
        let mut query = internal_event(&b, "independent");
        query.event = Event::InlineQuery {
            query_id: 42i64.into(),
            query: "ready".into(),
            offset: String::new(),
            chat_type: None,
            location: None,
        };
        assert_eq!(inbox.ingest(query).await.unwrap(), Admission::Accepted);
        assert_eq!(
            inbox.ingest(internal_event(&a, "second")).await.unwrap(),
            Admission::Duplicate
        );
        let (scopes, _) = store.scan_ready(None, 0, 8).await.unwrap().into_parts();
        assert_eq!(scopes, vec![a.clone(), b.clone()]);
        let (candidates, _) = inbox.discover(None, 8).await.unwrap();
        assert_eq!(
            candidates
                .into_iter()
                .map(|candidate| (candidate.scope, candidate.priority))
                .collect::<Vec<_>>(),
            [(a.clone(), Priority::Normal), (b.clone(), Priority::Query)]
        );

        let control = store.load_control(&a).await.unwrap();
        let expired = StorageBudget::until(Instant::now(), "claim read expired");
        assert!(matches!(
            store.load_inbox_head(&a, 0, None, expired).await,
            Err(StoreError::Unavailable(reason)) if reason == "claim read expired"
        ));
        assert_eq!(store.load_control(&a).await.unwrap(), control);

        let ttl = Duration::from_secs(10);
        let (left, right) = tokio::join!(inbox.claim(&a, ttl), inbox.claim(&a, ttl));
        let (left, right) = (left.unwrap(), right.unwrap());
        assert_ne!(left.is_some(), right.is_some());
        let claim = left.or(right).unwrap();
        assert_eq!(
            (claim.entry.sequence, claim.entry.envelope.id.0.as_str()),
            (first, "first")
        );
        let before_expiry = inbox
            .claim(&b, Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        let expires = store
            .load_control(&b)
            .await
            .unwrap()
            .unwrap()
            .inbox
            .lease
            .unwrap()
            .expires_at_ms;
        assert!(
            store
                .load_inbox_head(&b, expires - 1, None, test_claim_budget())
                .await
                .unwrap()
                .unwrap()
                .entry
                .is_none()
        );
        let expired = store
            .load_inbox_head(&b, expires, Some(2), test_claim_budget())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            expired.entry.unwrap().sequence,
            before_expiry.entry.sequence
        );
        assert!(
            store
                .load_inbox_head(&b, expires, Some(1), test_claim_budget())
                .await
                .unwrap()
                .unwrap()
                .entry
                .is_none()
        );
        inbox.fail(&claim, "needs review", None).await.unwrap();
        assert!(inbox.claim(&a, ttl).await.unwrap().is_none());
        let held = store
            .load_inbox_head(&a, u64::MAX, None, test_claim_budget())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(held.control.inbox.head.unwrap().sequence, first);
        assert!(held.entry.is_none());
        assert!(
            store
                .scan_ready(None, 0, 8)
                .await
                .unwrap()
                .into_parts()
                .0
                .is_empty()
        );

        drop(inbox);
        drop(store);
        let store = open().await;
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let held = inbox.inspect(&a).await.unwrap();
        assert_eq!(held.queue[0].last_error.as_deref(), Some("needs review"));
        assert_eq!(
            held.queue
                .iter()
                .map(|entry| entry.sequence)
                .collect::<Vec<_>>(),
            [first, first + 1, first + 2],
        );
        inbox
            .resolve_held(&a, held.held_head().unwrap(), HeldResolution::Retry)
            .await
            .unwrap();
        let retry = inbox.claim(&a, ttl).await.unwrap().unwrap();
        assert_eq!(retry.entry.sequence, first);
        assert!(matches!(
            inbox.complete(&claim).await,
            Err(StoreError::LeaseLost)
        ));
        inbox.complete(&retry).await.unwrap();
        assert_eq!(
            inbox.ingest(internal_event(&a, "first")).await.unwrap(),
            Admission::Duplicate
        );

        let mut before = store.load(&a).await.unwrap().unwrap();
        let expected = before.control();
        // Simulate a compound application checkpoint plus queue update.
        let mut proposed = StateRow {
            control: expected,
            state: before.state,
        };
        proposed.control.version += 1;
        proposed.control.state_revision += 1;
        proposed
            .state
            .data
            .insert("checkpoint".into(), "second".into());
        assert_eq!(before.inbox.pop_head().unwrap().sequence, first + 1);
        assert!(
            store
                .compare_exchange_state(&a, expected, &proposed, Some(&before.inbox), None)
                .await
                .unwrap()
        );
        proposed
            .state
            .data
            .insert("checkpoint".into(), "stale".into());
        before.inbox.queue.clear();
        assert!(
            !store
                .compare_exchange_state(&a, expected, &proposed, Some(&before.inbox), None)
                .await
                .unwrap()
        );
        let committed = store.load(&a).await.unwrap().unwrap();
        assert_eq!(
            committed.state.get::<&str>("checkpoint").unwrap(),
            Some("second")
        );
        assert_eq!(
            committed.inbox.receipts.back().unwrap().outcome,
            ReceiptOutcome::Completed
        );
        let third = inbox.claim(&a, ttl).await.unwrap().unwrap();
        assert_eq!(
            (third.entry.sequence, third.entry.envelope.id.0.as_str()),
            (first + 2, "third")
        );
        inbox.complete(&third).await.unwrap();
        let rows = store
            .load_inboxes(&[b.clone(), a, b.clone()])
            .await
            .unwrap();
        assert!(rows[1].as_ref().unwrap().inbox.queue.is_empty());
        for index in [0, 2] {
            assert_eq!(
                rows[index].as_ref().unwrap().inbox.queue[0].envelope.id.0,
                "independent"
            );
        }
        let expiry = Clock::new()
            .instant_at_ms(expires.saturating_add(2))
            .unwrap_or_else(Instant::now);
        tokio::time::sleep_until(expiry).await;
        let successor = inbox.claim(&b, ttl).await.unwrap().unwrap();
        assert_eq!(successor.entry.sequence, before_expiry.entry.sequence);
        assert_eq!(successor.attempt, 2);
        assert!(matches!(
            inbox.complete(&before_expiry).await,
            Err(StoreError::LeaseLost)
        ));
        inbox.complete(&successor).await.unwrap();

        inbox.ingest(internal_event(&b, "unstarted")).await.unwrap();
        let unstarted = inbox.claim(&b, ttl).await.unwrap().unwrap();
        let current = store.load_control(&b).await.unwrap().unwrap();
        let expires_at_ms = current.inbox.lease.unwrap().expires_at_ms;
        let mut refund = current;
        refund.version += 1;
        refund.inbox.refund_attempt().unwrap();
        assert!(matches!(
            store.compare_exchange_lease(&b, current, refund, None).await,
            Err(StoreError::Busy { until_ms }) if until_ms == expires_at_ms,
        ));
        let clock = Clock::new();
        let deadline = WriteDeadline::from_clock(&clock, expires_at_ms).unwrap();
        assert!(
            store
                .compare_exchange_lease(&b, current, refund, Some(deadline))
                .await
                .unwrap()
        );
        let reloaded = store.load(&b).await.unwrap().unwrap();
        assert!(reloaded.inbox.lease.is_none());
        assert_eq!(reloaded.inbox.head_attempts, 0);
        let retry = inbox.claim(&b, ttl).await.unwrap().unwrap();
        assert_eq!(retry.attempt, 1);
        assert_eq!(retry.token.fence, unstarted.token.fence + 1);
        assert!(matches!(
            inbox.complete(&unstarted).await,
            Err(StoreError::LeaseLost)
        ));
        inbox.complete(&retry).await.unwrap();

        // The storage clock, not the worker's clock, is authoritative for
        // retry delays. The control CAS must reject a grant without changing
        // either attempts or lease even if the client proposes valid fencing.
        inbox.ingest(internal_event(&b, "delayed")).await.unwrap();
        let record = store.load(&b).await.unwrap().unwrap();
        let mut delayed = record.inbox;
        let due = Clock::new().now() + 60_000;
        delayed.queue[0].not_before_ms = due;
        let current = store.load_control(&b).await.unwrap().unwrap();
        assert!(
            store
                .compare_exchange_inbox(&b, current, &delayed, None)
                .await
                .unwrap()
        );
        let current = store.load_control(&b).await.unwrap().unwrap();
        let grant = current
            .grant_inbox(Lease {
                token: LeaseToken {
                    owner: Uuid::new_v4(),
                    fence: current.inbox.fence + 1,
                },
                expires_at_ms: due + 60_000,
            })
            .unwrap();
        let mut wrong = grant;
        wrong.inbox.head.as_mut().unwrap().attempts += 1;
        assert!(matches!(
            store.compare_exchange_lease(&b, current, wrong, None).await,
            Err(StoreError::Invalid(_)),
        ));
        assert!(matches!(
            store.compare_exchange_lease(&b, current, grant, None).await,
            Err(StoreError::Busy { until_ms }) if until_ms == due,
        ));
        let mut early_hold = delayed.clone();
        early_hold.queue[0].status = crate::inbox::EntryStatus::Held;
        early_hold.queue[0].not_before_ms = 0;
        assert!(matches!(
            store.compare_exchange_inbox(&b, current, &early_hold, None).await,
            Err(StoreError::Busy { until_ms }) if until_ms == due,
        ));
        assert_eq!(store.load_control(&b).await.unwrap(), Some(current));
        assert!(inbox.claim(&b, ttl).await.unwrap().is_none());
        let far_future = (1u64 << 63) + 257;
        delayed.queue[0].not_before_ms = far_future;
        let attempts = (1 << 31) | 0x0102;
        delayed.head_attempts = attempts;
        assert!(
            store
                .compare_exchange_inbox(&b, current, &delayed, None)
                .await
                .unwrap()
        );
        let early = store
            .load_inbox_head(&b, far_future - 1, None, test_claim_budget())
            .await
            .unwrap()
            .unwrap();
        assert!(early.entry.is_none());
        for (limit, projected) in [
            (Some(attempts), false),
            (Some(attempts + 1), true),
            (None, true),
        ] {
            let due = store
                .load_inbox_head(&b, far_future, limit, test_claim_budget())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                due.entry.as_ref().map(|entry| entry.envelope.id.0.as_str()),
                projected.then_some("delayed")
            );
        }

        let c = Scope::private(BotId(93), UserId(3));
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        let job = JobId("completion-follow-up".into());
        let schedule = |due_at_ms| {
            Schedule::once(
                job.clone(),
                "follow-up".into(),
                serde_json::Value::Null,
                due_at_ms,
            )
        };
        scheduler.schedule(&c, schedule(u64::MAX)).await.unwrap();
        for id in ["head", "next", "tail"] {
            inbox.ingest(internal_event(&c, id)).await.unwrap();
        }
        let claimed = inbox.claim(&c, ttl).await.unwrap().unwrap();
        let (finished, renewed) =
            tokio::join!(inbox.complete(&claimed), inbox.renew(&claimed, ttl * 2));
        finished.unwrap();
        assert!(matches!(renewed, Ok(()) | Err(StoreError::LeaseLost)));
        assert_eq!(
            inbox.ingest(internal_event(&c, "head")).await.unwrap(),
            Admission::Duplicate
        );
        assert_eq!(
            scheduler.status(&c, &job).await.unwrap(),
            Some(Status::Scheduled {
                due_at_ms: u64::MAX
            })
        );

        // A queued occurrence stays behind ordinary FIFO entries and uses
        // the scheduler-aware completion path when it reaches the head.
        scheduler.schedule(&c, schedule(0)).await.unwrap();
        inbox.discover(None, 8).await.unwrap();
        assert_eq!(
            scheduler.status(&c, &job).await.unwrap(),
            Some(Status::Queued)
        );
        for id in ["next", "tail"] {
            let claim = inbox.claim(&c, ttl).await.unwrap().unwrap();
            assert_eq!(claim.entry.envelope.id.0, id);
            inbox.complete(&claim).await.unwrap();
        }
        let occurrence = inbox.claim(&c, ttl).await.unwrap().unwrap();
        assert_eq!(occurrence.entry.job.as_ref().unwrap().id, job);
        inbox.complete(&occurrence).await.unwrap();
        assert_eq!(
            scheduler.status(&c, &job).await.unwrap(),
            Some(Status::Complete { completed: 1 })
        );
        let settled = inbox.inspect(&c).await.unwrap();
        assert_eq!(settled.receipts.len(), 4);
        assert!(settled.queue.is_empty() && settled.lease.is_none());
        assert_eq!(
            store
                .load_control(&c)
                .await
                .unwrap()
                .unwrap()
                .inbox
                .queued_job_count,
            0
        );

        scheduler.schedule(&c, schedule(0)).await.unwrap();
        inbox.discover(None, 8).await.unwrap();
        let cancelled = inbox.claim(&c, ttl).await.unwrap().unwrap();
        assert_eq!(cancelled.attempt, 1);
        inbox
            .ingest(internal_event(&c, "after-cancellation"))
            .await
            .unwrap();
        scheduler.cancel(&c, job).await.unwrap();
        let expiry = store
            .load_control(&c)
            .await
            .unwrap()
            .unwrap()
            .inbox
            .lease
            .unwrap()
            .expires_at_ms;
        for cutoff in [expiry - 1, expiry] {
            let inactive = store
                .load_inbox_head(&c, cutoff, None, test_claim_budget())
                .await
                .unwrap()
                .unwrap();
            assert!(inactive.entry.is_none());
        }
        assert!(inbox.claim(&c, ttl).await.unwrap().is_none());
        inbox.release_claim(&c, cancelled.fence()).await.unwrap();
        let inactive = store
            .load_inbox_head(&c, 0, None, test_claim_budget())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(inactive.control.inbox.queued_job_count, 1);
        assert!(!inactive.control.inbox.head.unwrap().active);
        assert!(inactive.entry.is_none());
        let successor = inbox.claim(&c, ttl).await.unwrap().unwrap();
        assert_eq!(successor.entry.envelope.id.0, "after-cancellation");
        assert_eq!(successor.attempt, 1);
        inbox.complete(&successor).await.unwrap();
        let settled = inbox.inspect(&c).await.unwrap();
        assert!(settled.queue.is_empty());
        assert_eq!(settled.head_attempts, 0);

        // Complete a recurring head with two queued followers. Only one
        // schedule changes; settling a cancelled head must not revive it.
        let recurring = JobId("a-recurring".into());
        let cancelled = JobId("b-cancelled".into());
        let tail = JobId("c-tail".into());
        let due = inbox.now();
        let body = serde_json::json!({
            "offset": -0.0, "array": [u64::MAX, "unchanged"], "data": "x".repeat(32 * 1024),
        });
        for id in [&recurring, &cancelled, &tail] {
            let mut spec = Schedule::once(id.clone(), "native".into(), body.clone(), due);
            if *id == recurring {
                spec.recurrence = crate::scheduler::Recurrence::FixedRate(
                    std::num::NonZeroU64::new(60_000).unwrap(),
                );
            }
            scheduler.schedule(&c, spec).await.unwrap();
        }
        inbox.discover(None, 8).await.unwrap();
        let head = inbox.claim(&c, ttl).await.unwrap().unwrap();
        assert_eq!(head.entry.job.as_ref().unwrap().id, recurring);
        inbox.complete(&head).await.unwrap();
        let snapshot = inbox.inspect(&c).await.unwrap();
        let job = &snapshot.jobs[&recurring];
        assert_eq!(job.occurrence, 1);
        assert_eq!(job.next_due_at_ms, due + 60_000);
        assert_eq!(job.schedule.token, head.entry.job.as_ref().unwrap().token);
        assert_eq!(
            job.schedule.payload["offset"].as_f64().unwrap().to_bits(),
            (-0.0f64).to_bits()
        );
        assert_eq!(job.schedule.payload["array"], body["array"]);
        assert_eq!(job.schedule.payload["data"], body["data"]);
        assert_eq!(snapshot.queue.len(), 2);
        assert_eq!(
            snapshot.receipts.back().unwrap().sequence,
            head.entry.sequence
        );

        let second = inbox.claim(&c, ttl).await.unwrap().unwrap();
        assert_eq!(second.entry.job.as_ref().unwrap().id, cancelled);
        scheduler.cancel(&c, cancelled.clone()).await.unwrap();
        inbox.complete(&second).await.unwrap();
        assert_eq!(
            scheduler.status(&c, &cancelled).await.unwrap(),
            Some(Status::Cancelled)
        );
        let third = inbox.claim(&c, ttl).await.unwrap().unwrap();
        assert_eq!(third.entry.job.as_ref().unwrap().id, tail);
        inbox.complete(&third).await.unwrap();
        let control = store.load_control(&c).await.unwrap().unwrap();
        assert_eq!(control.inbox.queued_job_count, 0);
        assert_eq!(control.ready_at_ms(), Some(due + 60_000));
    }

    #[tokio::test]
    async fn inbox_conformance_memory() {
        let store = Arc::new(MemoryStore::default());
        inbox_protocol(async || store.clone() as Arc<dyn Store>).await;
    }

    #[tokio::test(start_paused = true)]
    async fn memory_settles_recurring_and_cancelled_heads_without_losing_readiness() {
        use crate::inbox::{FollowUp, Inbox, ScopeWork};
        use crate::scheduler::{JobId, Recurrence, Schedule, Scheduler, Status};

        for pin_snapshot in [false, true] {
            let store = Arc::new(MemoryStore::default());
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
            let scope = Scope::private(BotId(1), UserId(2));
            let due = inbox.now();
            let recurring = JobId("a-recurring".into());
            let cancelled = JobId("b-cancelled".into());
            let job = |id: &JobId, at| {
                Schedule::once(
                    id.clone(),
                    "maintenance".into(),
                    serde_json::Value::Null,
                    at,
                )
            };
            let mut first = job(&recurring, due);
            first.recurrence = Recurrence::FixedRate(std::num::NonZeroU64::new(1_000).unwrap());
            scheduler.schedule(&scope, first).await.unwrap();
            scheduler
                .schedule(&scope, job(&cancelled, due))
                .await
                .unwrap();
            scheduler
                .schedule(&scope, job(&JobId("future".into()), due + 2_500))
                .await
                .unwrap();
            inbox.discover(None, 1).await.unwrap();

            let ttl = Duration::from_secs(10);
            let claim = inbox.claim(&scope, ttl).await.unwrap().unwrap();
            assert_eq!(claim.entry.job.as_ref().unwrap().id, recurring);
            let snapshot = pin_snapshot.then(|| store.pin_inbox(&scope).unwrap().unwrap());
            tokio::time::advance(Duration::from_millis(2_100)).await;
            assert!(matches!(
                inbox.complete_fenced(&scope, claim.fence()).await.unwrap(),
                FollowUp::Known(ScopeWork::Ready(_))
            ));
            assert_eq!(
                scheduler.status(&scope, &recurring).await.unwrap(),
                Some(Status::Scheduled {
                    due_at_ms: due + 3_000
                })
            );
            let next = store.load_control(&scope).await.unwrap().unwrap().inbox;
            assert_eq!(next.queued_job_count, 1);
            assert_eq!(next.next_schedule_at(), Some(due + 2_500));
            if let Some(old) = snapshot {
                assert_eq!(old.control.inbox.queued_job_count, 2);
                assert_eq!(old.view().queue[0].sequence, claim.entry.sequence);
                assert!(old.view().receipts.is_empty());
            }

            let claim = inbox.claim(&scope, ttl).await.unwrap().unwrap();
            assert_eq!(claim.entry.job.as_ref().unwrap().id, cancelled);
            scheduler.cancel(&scope, cancelled.clone()).await.unwrap();
            inbox.complete(&claim).await.unwrap();
            assert_eq!(
                scheduler.status(&scope, &cancelled).await.unwrap(),
                Some(Status::Cancelled)
            );
            let settled = inbox.inspect(&scope).await.unwrap();
            assert!(settled.queue.is_empty() && settled.lease.is_none());
            assert_eq!(settled.receipts.len(), 2);
            assert_eq!(
                store
                    .load_control(&scope)
                    .await
                    .unwrap()
                    .unwrap()
                    .inbox
                    .queued_job_count,
                0
            );
            let ready = store.scan_ready(None, due + 2_100, 8).await.unwrap();
            assert_eq!(ready.next_due_ms(), Some(due + 2_500));
            assert!(ready.into_parts().0.is_empty());
        }
    }

    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn inbox_conformance_redb() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("inbox");
        inbox_protocol(async || Arc::new(RedbStore::open(&path).unwrap()) as Arc<dyn Store>).await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires a private PostgreSQL fixture in UIGRAM_POSTGRES_TEST_URL"]
    async fn inbox_conformance_postgres() {
        let url = std::env::var("UIGRAM_POSTGRES_TEST_URL").unwrap();
        let namespace = Uuid::new_v4().to_string();
        inbox_protocol(async || {
            Arc::new(PostgresStore::connect(&url, &namespace, 4).await.unwrap()) as Arc<dyn Store>
        })
        .await;
    }

    #[cfg(feature = "redis")]
    #[tokio::test]
    #[ignore = "requires a private Redis fixture in UIGRAM_REDIS_TEST_URL"]
    async fn inbox_conformance_redis() {
        let url = std::env::var("UIGRAM_REDIS_TEST_URL").unwrap();
        let namespace = Uuid::new_v4().to_string();
        inbox_protocol(async || {
            Arc::new(RedisStore::connect(&url, &namespace, 4).await.unwrap()) as Arc<dyn Store>
        })
        .await;
    }

    #[tokio::test]
    async fn owned_full_write_keeps_the_proposal_after_a_definite_miss() {
        let store = MemoryStore::default();
        let scope = Scope::private(BotId(1), UserId(10));
        let mut initial = Record::default();
        initial.state.data.insert("owner".into(), "first".into());
        let mut proposal = Cow::Owned(initial);
        assert!(
            store
                .compare_exchange_record(&scope, None, &mut proposal, None)
                .unwrap()
        );

        let mut candidate = Record::default();
        candidate.state.data.insert("owner".into(), "second".into());
        let mut proposal = Cow::Owned(candidate);
        assert!(
            !store
                .compare_exchange_record(&scope, None, &mut proposal, None)
                .unwrap()
        );
        let current = store.load(&scope).await.unwrap().unwrap();
        assert_eq!(current.state.get::<&str>("owner").unwrap(), Some("first"));

        proposal.to_mut().version = current.version + 1;
        assert!(
            store
                .compare_exchange_record(&scope, Some(current.control()), &mut proposal, None)
                .unwrap()
        );
        let current = store.load(&scope).await.unwrap().unwrap();
        assert_eq!(current.state.get::<&str>("owner").unwrap(), Some("second"));
    }

    #[tokio::test]
    async fn acknowledged_state_can_be_used_as_the_next_cas_snapshot() {
        async fn check(store: &dyn Store) {
            let scope = Scope::private(BotId(1), UserId(10));
            let mut row = StateRow::default();
            row.state.generation = 7;
            row.state.cooldown_until = crate::rate::Deadline::from_millis(u128::MAX);
            assert!(
                write_state(store, &scope, None, &mut row, None)
                    .await
                    .unwrap()
            );
            let first = row.control;
            row.control.version += 1;
            row.state.generation = 8;
            row.state.cooldown_until = crate::rate::Deadline::from_millis(1);
            row.state.pending.push_back(PendingOperation {
                id: OperationId(Uuid::new_v4()),
                generation: 8,
                planned: PlannedAction {
                    action: crate::plan::Action::Send {
                        message: crate::model::Message::text("send", "hello"),
                    },
                    reason: crate::plan::ActionReason::NewMessage,
                },
                delivery: DeliveryState::InFlight,
                attempts: 1,
                last_error: None,
                not_before_ms: crate::rate::Deadline::default(),
            });
            assert!(
                write_state(store, &scope, Some(first), &mut row, None)
                    .await
                    .unwrap()
            );
            let second = row.control;
            assert_eq!(second.handoff_readiness, HandoffReadiness::Blocked);
            row.control.version += 1;
            row.state.generation = 9;
            row.state.pending.clear();
            assert!(
                write_state(store, &scope, Some(second), &mut row, None)
                    .await
                    .unwrap()
            );
            let committed = store.load_state(&scope).await.unwrap().unwrap();
            assert_eq!(committed.control, row.control);
            assert_eq!(committed.state, row.state);
        }

        check(&MemoryStore::default()).await;
        #[cfg(feature = "redb")]
        {
            let directory = tempfile::tempdir().unwrap();
            check(&RedbStore::open(directory.path().join("state")).unwrap()).await;
        }
    }

    #[tokio::test]
    async fn conditional_lease_respects_a_newly_ineligible_checkpoint() {
        let store = Arc::new(MemoryStore::default());
        let repository = Repository::new(store.clone());
        let scope = Scope::private(BotId(1), UserId(10));
        let mut active = StateRow::default();
        active.state.generation = 1;
        assert!(
            write_state(store.as_ref(), &scope, None, &mut active, None)
                .await
                .unwrap()
        );
        let mut inactive = active.clone();
        inactive.control.version += 1;
        inactive.state.generation = 2;
        let racing_write = std::cell::Cell::new(Some(inactive));
        let claim = repository
            .claim_state_when::<StoreError>(
                &scope,
                Uuid::new_v4(),
                LeaseTiming {
                    clock: &repository.clock,
                    ttl: Duration::from_secs(30),
                },
                (None, None, None),
                |state| {
                    let eligible = state.unwrap().generation == 1;
                    if let Some(next) = racing_write.take() {
                        // Commit after the claimant read the active state,
                        // before its lease CAS can run.
                        assert!(store.compare_exchange_state_with(
                            &scope,
                            active.control,
                            &next,
                            None,
                            None,
                        )?);
                    }
                    Ok(eligible)
                },
            )
            .await
            .unwrap();
        let ControlFlow::Break(row) = claim else {
            panic!("the updated state must not be claimed");
        };
        assert_eq!(row.state.generation, 2);
        let committed = store.load_control(&scope).await.unwrap().unwrap();
        assert_eq!(committed, row.control);
        assert_eq!(committed.version, active.control.version + 1);
        assert!(committed.lease.is_none());
    }

    #[test]
    fn ready_page_separates_the_future_deadline_from_claims_and_continuations() {
        fn read_key<'a>(row: &'a (u64, &str)) -> Result<(u64, &'a str), StoreError> {
            Ok(*row)
        }

        let control = |row: &(u64, &str)| {
            Ok(RecordControl {
                inbox: InboxControl {
                    job_count: 1,
                    next_schedule_at: Some(row.0),
                    ..InboxControl::default()
                },
                ..RecordControl::default()
            })
        };

        let scope = Scope::private(BotId(1), UserId(10));
        let key = scope.storage_key();
        let due = (u64::MAX - 1, key.as_str());
        let future = (u64::MAX, key.as_str());
        let page =
            ReadyPage::from_ordered_rows(None, due.0, 2, [Ok(due), Ok(future)], read_key, control)
                .unwrap();
        assert_eq!(page.next_due_ms(), Some(u64::MAX));
        assert_eq!(page.into_parts(), (vec![scope], None));
        let full =
            ReadyPage::from_ordered_rows(None, due.0, 1, [Ok(due)], read_key, control).unwrap();
        assert_eq!(full.next_due_ms(), None);
        let (_, cursor) = full.into_parts();
        let lookahead = ReadyPage::from_ordered_rows(
            cursor.as_ref(),
            due.0,
            1,
            [Ok(future)],
            read_key,
            control,
        )
        .unwrap();
        assert_eq!(lookahead.next_due_ms(), Some(u64::MAX));
        assert_eq!(lookahead.into_parts(), (Vec::new(), None));
        assert!(matches!(
            ReadyPage::from_ordered_rows(
                None,
                due.0,
                2,
                [Ok(future), Ok(future)],
                read_key,
                control
            ),
            Err(StoreError::Corrupt(_))
        ));
        let invalid_future = (u64::MAX, "1|_|bWFpbg|i|_w");
        assert!(matches!(
            ReadyPage::from_ordered_rows(None, due.0, 2, [Ok(due), Ok(invalid_future)], read_key, control),
            Err(StoreError::Corrupt(message)) if message == "invalid stored scope key"
        ));
    }

    #[tokio::test]
    async fn batch_retry_keeps_a_successful_prefix_without_undershooting_a_half_batch() {
        let scopes = std::array::from_fn::<_, MAX_LOAD_BATCH, _>(|i| {
            Scope::private(BotId(1), UserId(i as i64 + 1))
        });
        for (short, full, cap) in [(6, 7, 6), (1, MAX_LOAD_BATCH, MAX_LOAD_BATCH / 2)] {
            let mut size = BatchSize::default();
            let mut reads = Vec::new();
            let mut read = |batch: &[Scope]| {
                reads.push(batch.len());
                std::future::ready(if batch.len() <= cap {
                    Ok(batch.len())
                } else {
                    Err(StoreError::BatchCapacity)
                })
            };
            let check = || Ok::<(), StoreError>(());
            let (_, prefix) = size.load(&scopes[..short], &mut read, check).await;
            assert_eq!(prefix.unwrap(), short);
            let (_, retry) = size.load(&scopes[..full], &mut read, check).await;
            assert_eq!(retry.unwrap(), cap);
            assert_eq!(reads, [short, full, cap]);
        }
    }

    #[cfg(any(feature = "redb", feature = "redis", feature = "postgres"))]
    #[test]
    fn packed_batch_keys_budget_distinct_scopes_and_restore_duplicate_slots() {
        let mut present = Scope::private(BotId(1), UserId(2));
        present.target = Target::Inline {
            id: "東京".repeat(24),
        };
        let missing = Scope::private(BotId(1), UserId(10));
        let present_key = present.storage_key();
        let missing_key = missing.storage_key();
        let max_key = present_key.len().max(missing_key.len());
        let packed_bytes = present_key.len() + missing_key.len();
        let scopes = [present.clone(), missing.clone(), present.clone(), missing];
        assert!(matches!(
            BatchKeys::with_limit(&scopes, max_key, packed_bytes - 1),
            Err(StoreError::BatchCapacity)
        ));

        let keys = BatchKeys::with_limit(&scopes, max_key, packed_bytes).unwrap();
        let mut records = keys.empty_records();
        let mut groups = keys.groups();
        assert_eq!(groups.next().unwrap().key, missing_key);
        let group = groups.next().unwrap();
        assert_eq!(group.key, present_key);
        records[group.index] = Some(42);
        assert!(groups.next().is_none());
        assert_eq!(keys.finish(records), [Some(42), None, Some(42), None]);

        let singleton = BatchKeys::with_limit(std::slice::from_ref(&present), max_key, 0).unwrap();
        assert_eq!(singleton.groups().next().unwrap().key, present_key);
        assert!(matches!(
            BatchKeys::with_limit(&[present, Scope::private(BotId(1), UserId(0))], max_key, 0),
            Err(StoreError::Invalid(_))
        ));
    }

    #[test]
    fn binary_page_keys_require_utf8_even_at_the_future_boundary() {
        fn raw<'a>(key: &'a &[u8]) -> Result<ScopeKeyRef<'a>, StoreError> {
            Ok(ScopeKeyRef::Raw(key))
        }

        let key = Scope::private(BotId(1), UserId(10)).storage_key();
        let invalid = b"\xff".as_slice();
        let mut page = PageBuilder::new(ScanBounds::new(None, 2), 0, raw);
        page.push(key.as_bytes()).unwrap();
        assert!(matches!(page.push(invalid), Err(StoreError::Corrupt(_))));

        fn ready<'a>(row: &'a (u64, &[u8])) -> Result<(u64, ScopeKeyRef<'a>), StoreError> {
            Ok((row.0, ScopeKeyRef::Raw(row.1)))
        }
        let mut page = ReadyPageBuilder::new(None, 1, 2, ready).unwrap();
        page.push((1, key.as_bytes()), |_, _, _| Ok(InboxControl::default()))
            .unwrap();
        assert!(matches!(
            page.push((2, invalid), |_, _, _| Ok(InboxControl::default())),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[tokio::test]
    async fn memory_ready_cursor_orders_opaque_bounds_within_tied_deadlines() {
        let store = MemoryStore::default();
        let [first, second] = [10, 2].map(|id| Scope::private(BotId(1), UserId(id)));
        let at = u64::MAX;
        for scope in [&second, &first] {
            let record = Record {
                inbox: Partition {
                    next_sequence: 1,
                    queue: VecDeque::from([Entry {
                        not_before_ms: at,
                        ..Entry::pending(0, internal_event(scope, "ready-tie"), None)
                    }]),
                    ..Partition::default()
                },
                ..Record::default()
            };
            assert!(
                store
                    .compare_exchange(scope, None, &record, None)
                    .await
                    .unwrap()
            );
        }
        let start = ReadyCursor::from_deadline(at);
        let future = store.scan_ready(Some(&start), at - 1, 1).await.unwrap();
        assert_eq!(future.next_due_ms(), Some(at));
        assert_eq!(future.into_parts(), (Vec::new(), None));

        let (scopes, cursor) = store
            .scan_ready(Some(&start), at, 1)
            .await
            .unwrap()
            .into_parts();
        assert_eq!(scopes.as_slice(), std::slice::from_ref(&first));
        let cursor = cursor.unwrap();
        assert_eq!(cursor, ReadyCursor::after_key(at, first.storage_key()));

        let exclusive =
            ReadyCursor::after_key(at, format!("{}\0suffix", cursor.scope_key().unwrap()));
        for lower in [&cursor, &exclusive] {
            let (scopes, cursor) = store
                .scan_ready(Some(lower), at, 1)
                .await
                .unwrap()
                .into_parts();
            assert_eq!(scopes.as_slice(), std::slice::from_ref(&second));
            let end = store.scan_ready(cursor.as_ref(), at, 1).await.unwrap();
            assert_eq!(end.next_due_ms(), None);
            assert_eq!(end.into_parts(), (Vec::new(), None));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn compound_render_rebuilds_after_a_concurrent_inbox_write() {
        use futures_util::FutureExt as _;

        let store = Arc::new(MemoryStore::default());
        let repo = Repository::new(store.clone());
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        let scope = Scope::private(BotId(1), UserId(10));
        inbox
            .ingest(internal_event(&scope, "pending"))
            .await
            .unwrap();
        let claimed = repo
            .claim_with_state(&scope, Uuid::new_v4(), Duration::from_secs(5))
            .await
            .unwrap();
        let mut competing = repo
            .load_inbox_proposal(&scope)
            .await
            .unwrap()
            .unwrap()
            .into_owned();
        competing.inbox.queue[0].not_before_ms = 5;
        let first = std::cell::Cell::new(true);
        let state = State {
            generation: 1,
            ..claimed.state
        };
        let (revision, state) = repo
            .save_render_inbox::<StoreError>(
                &scope,
                (claimed.token, claimed.revision),
                state,
                &repo.clock,
                RenderInboxEffects {
                    fence: None,
                    release: true,
                    inspect: Some(|_: InboxView<'_>, _| {
                        if first.replace(false) {
                            assert!(
                                store
                                    .compare_exchange_inbox(
                                        &scope,
                                        competing.control,
                                        &competing.inbox,
                                        None
                                    )
                                    .now_or_never()
                                    .unwrap()
                                    .unwrap()
                            );
                        }
                        Ok(())
                    }),
                    update: Some(|partition: &mut Partition| {
                        partition.queue[0].not_before_ms += 10;
                        Ok(())
                    }),
                },
                (None, None, None),
            )
            .await
            .unwrap();
        let committed = store.load(&scope).await.unwrap().unwrap();
        assert_eq!(committed.state, state);
        assert_eq!(committed.state_revision, revision);
        assert_eq!(committed.inbox.queue[0].not_before_ms, 15);
        assert!(committed.lease.is_none());
    }

    #[tokio::test]
    async fn malformed_queued_identity_cannot_be_written_or_restored() {
        let store = Arc::new(MemoryStore::default());
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        let scope = Scope::private(BotId(1), UserId(10));
        for id in ["pending", "later", "last"] {
            inbox.ingest(internal_event(&scope, id)).await.unwrap();
        }
        let saved = store.load(&scope).await.unwrap().unwrap();
        let expected = saved.control();
        let target = MemoryStore::default();
        let too_long = "x".repeat(257);
        let wrong_scope = Scope::private(BotId(1), UserId(11));
        for (index, id, actor, event_scope) in [
            (0, "", None, &scope),
            (0, too_long.as_str(), None, &scope),
            (0, "normal", Some(UserId(0)), &scope),
            (0, "normal", Some(UserId(-1)), &scope),
            (0, "job:reserved", None, &scope),
            (0, "normal", None, &wrong_scope),
            (1, "pending", None, &scope),
            (2, "later", None, &scope),
        ] {
            let mut record = saved.clone();
            let mut envelope = internal_event(event_scope, id);
            envelope.actor = actor;
            record.inbox.queue[index].envelope = Arc::new(envelope);
            assert!(matches!(
                target.compare_exchange(&scope, None, &record, None).await,
                Err(StoreError::Corrupt(_))
            ));
            assert_eq!(target.load_control(&scope).await.unwrap(), None);

            #[cfg(feature = "archive")]
            {
                let payload = serde_json::to_string(&record).unwrap();
                assert!(matches!(
                    archive::verify_record(&scope, &payload),
                    Err(archive::Error::Store(StoreError::Corrupt(_)))
                ));
            }

            #[cfg(any(feature = "redb", feature = "postgres", feature = "redis"))]
            if event_scope == &scope {
                let key = scope.storage_key();
                let mut metadata = Vec::new();
                parts::encode_inbox_metadata(&key, &record.inbox, &mut metadata, 4096).unwrap();
                let mut inbox =
                    parts::InboxRows::new(&key, &scope, &metadata, expected.inbox).unwrap();
                let mut encoded = Vec::new();
                for entry in &record.inbox.queue {
                    encoded.clear();
                    parts::encode_queue_entry(&key, entry, &mut encoded, 4096).unwrap();
                    inbox.push(entry.sequence, &encoded).unwrap();
                }
                assert!(matches!(inbox.finish(), Err(StoreError::Corrupt(_))));
            }

            assert!(matches!(
                store
                    .compare_exchange_inbox(&scope, expected, &record.inbox, None)
                    .await,
                Err(StoreError::Corrupt(_))
            ));
            assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn raw_store_writes_and_archive_verification_enforce_job_payload_depth() {
        use crate::{
            inbox::Inbox,
            scheduler::{Schedule, Scheduler},
        };

        let scope = Scope::private(BotId(1), UserId(10));
        let deep = Arc::new((0..121).fold(serde_json::Value::Null, |value, _| {
            serde_json::Value::Array(vec![value])
        }));
        let store = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        inbox
            .ingest(internal_event(&scope, "ordinary"))
            .await
            .unwrap();
        let scheduler = Scheduler::new(inbox.clone(), Default::default()).unwrap();
        let id = JobId("scheduled".into());
        let mut schedule =
            Schedule::once(id.clone(), "scheduled".into(), serde_json::Value::Null, 0);
        scheduler.schedule(&scope, schedule.clone()).await.unwrap();
        inbox.discover(None, 1).await.unwrap();
        let queued = store.load(&scope).await.unwrap().unwrap();
        assert!(queued.inbox.queue[1].job.is_some());
        let expected = queued.control();
        let target = MemoryStore::default();

        for (index, detached, reason) in [
            (
                0,
                false,
                "queued internal payload exceeds record nesting limit",
            ),
            (
                1,
                true,
                "detached occurrence payload exceeds record nesting limit",
            ),
            (
                1,
                false,
                "retained schedule payload exceeds record nesting limit",
            ),
        ] {
            let mut proposal = queued.clone();
            let envelope = Arc::make_mut(&mut proposal.inbox.queue[index].envelope);
            let Event::Internal { payload, .. } = &mut envelope.event else {
                panic!("expected an internal event");
            };
            *payload = Arc::clone(&deep);
            if detached {
                proposal.inbox.jobs.remove(&id);
            } else if index == 1 {
                proposal.inbox.jobs.get_mut(&id).unwrap().schedule.payload = Arc::clone(&deep);
            }
            assert!(matches!(
                target.compare_exchange(&scope, None, &proposal, None).await,
                Err(StoreError::Corrupt(message)) if message == reason
            ));
            assert!(matches!(
                store.compare_exchange_inbox(&scope, expected, &proposal.inbox, None).await,
                Err(StoreError::Corrupt(message)) if message == reason
            ));
        }
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
        assert_eq!(target.load_control(&scope).await.unwrap(), None);

        schedule.payload = deep;
        let mut dormant = Record::default();
        dormant.inbox.jobs.insert(id, Job::scheduled(&schedule));
        assert!(matches!(
            target.compare_exchange(&scope, None, &dormant, None).await,
            Err(StoreError::Corrupt(_))
        ));
        #[cfg(feature = "archive")]
        {
            // A dormant schedule fits in the JSON record, but cannot fit once
            // queued. Verifying its archive must still reject it.
            let body = serde_json::to_string(&dormant).unwrap();
            assert!(Record::parse_archive(&body).is_ok());
            assert!(matches!(
                archive::verify_record(&scope, &body),
                Err(archive::Error::Store(StoreError::Corrupt(message)))
                    if message == "retained schedule payload exceeds record nesting limit"
            ));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn first_write_requires_both_grants_to_be_live_and_never_overwrites() {
        let source = Arc::new(MemoryStore::default());
        let inbox = crate::inbox::Inbox::new(source.clone(), Default::default()).unwrap();
        let scope = Scope::private(BotId(1), UserId(10));
        inbox
            .ingest(internal_event(&scope, "pending"))
            .await
            .unwrap();
        inbox
            .claim(&scope, Duration::from_secs(60))
            .await
            .unwrap()
            .unwrap();
        let mut record = source.load(&scope).await.unwrap().unwrap();
        record.version = 0;
        let store = MemoryStore::default();
        let expired = store.clock.now();
        let live = expired + 60_000;
        let mut render = Lease {
            token: LeaseToken {
                owner: Uuid::new_v4(),
                fence: 1,
            },
            expires_at_ms: live,
        };
        record.fence = render.token.fence;
        let inbox_lease = record.inbox.lease.as_mut().unwrap();
        inbox_lease.expires_at_ms = expired;
        record.lease = Some(render);
        assert_eq!(
            store.compare_exchange(&scope, None, &record, None).await,
            Err(StoreError::LeaseLost)
        );
        record.inbox.lease.as_mut().unwrap().expires_at_ms = live;
        render.expires_at_ms = expired;
        record.lease = Some(render);
        assert_eq!(
            store.compare_exchange(&scope, None, &record, None).await,
            Err(StoreError::LeaseLost)
        );
        assert!(store.load_control(&scope).await.unwrap().is_none());
        assert!(store.scan(None, 1).await.unwrap().scopes().is_empty());
        assert!(
            store
                .scan_ready(None, live, 1)
                .await
                .unwrap()
                .into_parts()
                .0
                .is_empty()
        );

        record.lease.as_mut().unwrap().expires_at_ms = live;
        assert_eq!(
            store.compare_exchange(&scope, None, &record, None).await,
            Ok(true)
        );
        let expected = record.control();
        record.lease.as_mut().unwrap().expires_at_ms = expired;
        assert_eq!(
            store.compare_exchange(&scope, None, &record, None).await,
            Ok(false)
        );
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
    }

    #[tokio::test(start_paused = true)]
    async fn state_creation_uses_the_earlier_proposal_or_grant_and_preserves_the_winner() {
        let store = MemoryStore::default();
        let scope = Scope::private(BotId(1), UserId(11));
        let expires =
            WriteDeadline::proposal(&store.clock, Instant::now() + Duration::from_secs(1));
        tokio::time::advance(Duration::from_secs(1)).await;
        let mut next = StateRow::default();
        assert_eq!(
            write_state(&store, &scope, None, &mut next, Some(expires)).await,
            Err(StoreError::ProposalExpired)
        );
        assert!(store.load_control(&scope).await.unwrap().is_none());

        next.control.fence = 1;
        next.control.lease = Some(Lease {
            token: LeaseToken {
                owner: Uuid::new_v4(),
                fence: 1,
            },
            expires_at_ms: store.clock.now(),
        });
        let live = WriteDeadline::proposal(&store.clock, Instant::now() + Duration::from_secs(5));
        assert_eq!(
            write_state(&store, &scope, None, &mut next, Some(live)).await,
            Err(StoreError::LeaseLost)
        );
        next.control.lease.as_mut().unwrap().expires_at_ms += 10_000;
        assert_eq!(
            write_state(&store, &scope, None, &mut next, Some(live)).await,
            Ok(true)
        );
        let winner = next.control;
        assert_eq!(
            write_state(&store, &scope, None, &mut next, Some(expires)).await,
            Ok(false)
        );
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(winner));
    }

    #[tokio::test(start_paused = true)]
    async fn whole_write_cannot_revoke_either_live_owner() {
        use crate::inbox::Inbox;

        let store = Arc::new(MemoryStore::default());
        let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
        let scope = Scope::private(BotId(1), UserId(7));
        inbox
            .ingest(internal_event(&scope, "pending"))
            .await
            .unwrap();
        let repository = inbox.repository();
        repository
            .claim(&scope, Uuid::new_v4(), Duration::from_millis(50))
            .await
            .unwrap();
        inbox
            .claim(&scope, Duration::from_millis(100))
            .await
            .unwrap()
            .unwrap();
        let mut next = store.load(&scope).await.unwrap().unwrap();
        let expected = next.control();
        let until_ms = expected.inbox.lease.unwrap().expires_at_ms;
        next.version += 1;
        next.state_revision += 1;
        next.fence += 1;
        next.inbox.fence += 1;
        next.lease = None;
        next.inbox.lease = None;
        assert_eq!(
            store
                .compare_exchange(&scope, Some(expected), &next, None)
                .await,
            Err(StoreError::Busy { until_ms })
        );
        let elapsed = store.clock.instant_at_ms(until_ms).unwrap();
        tokio::time::advance(elapsed.saturating_duration_since(Instant::now())).await;
        let mut stale = expected;
        stale.state_revision += 1;
        assert_eq!(
            store
                .compare_exchange(&scope, Some(stale), &next, None)
                .await,
            Ok(false)
        );
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
        assert_eq!(
            store
                .compare_exchange(&scope, Some(expected), &next, None)
                .await,
            Ok(true)
        );
        let stored = store.load(&scope).await.unwrap().unwrap();
        assert_eq!(stored.control(), next.control());
        assert_eq!(stored.inbox.queue[0].envelope.id.0, "pending");
    }

    #[tokio::test(start_paused = true)]
    async fn expired_render_owner_cannot_renew_or_grant_an_expired_replacement() {
        let store = Arc::new(MemoryStore::default());
        let scope = Scope::private(BotId(1), UserId(8));
        let repository = Repository::new(store.clone());
        let token = repository
            .claim(&scope, Uuid::new_v4(), Duration::from_secs(5))
            .await
            .unwrap();
        let mut whole = store.load(&scope).await.unwrap().unwrap();
        let expected = whole.control();
        let mut renewal = expected;
        renewal.version += 1;
        renewal.lease.as_mut().unwrap().expires_at_ms += 5_000;
        let release = StateRow {
            control: RecordControl {
                version: renewal.version,
                lease: None,
                ..expected
            },
            state: State::default(),
        };
        let until_ms = expected.lease.unwrap().expires_at_ms;
        assert!(matches!(
            store
                .compare_exchange_lease(
                    &scope,
                    expected,
                    RecordControl {
                        generation: expected.generation + 1,
                        ..renewal
                    },
                    None,
                )
                .await,
            Err(StoreError::Invalid(_))
        ));
        let cutoff = WriteDeadline::proposal(&store.clock, Instant::now() + Duration::from_secs(1));
        for deadline in [None, Some(cutoff)] {
            assert_eq!(
                store
                    .compare_exchange_state(&scope, expected, &release, None, deadline)
                    .await,
                Err(StoreError::Busy { until_ms })
            );
        }
        let mut takeover = renewal;
        takeover.fence += 1;
        takeover.lease = Some(Lease {
            token: LeaseToken {
                owner: Uuid::new_v4(),
                fence: takeover.fence,
            },
            expires_at_ms: until_ms,
        });
        assert_eq!(
            store
                .compare_exchange_lease(&scope, expected, takeover, None)
                .await,
            Err(StoreError::Busy { until_ms })
        );

        let expiry = store.clock.instant_at_ms(until_ms).unwrap();
        tokio::time::advance(expiry.saturating_duration_since(Instant::now())).await;
        // A caller's later deadline cannot revive the lease.
        let caller = WriteDeadline::from_clock(&store.clock, until_ms + 60_000).unwrap();
        for proposal in [renewal, takeover] {
            assert_eq!(
                store
                    .compare_exchange_lease(&scope, expected, proposal, Some(caller))
                    .await,
                Err(StoreError::LeaseLost)
            );
        }
        whole.version = renewal.version;
        whole.lease = renewal.lease;
        assert_eq!(
            store
                .compare_exchange(&scope, Some(expected), &whole, None)
                .await,
            Err(StoreError::LeaseLost)
        );
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
        takeover.lease.as_mut().unwrap().expires_at_ms += 5_000;
        assert_eq!(
            store
                .compare_exchange_lease(&scope, expected, takeover, None)
                .await,
            Ok(true)
        );
        assert_eq!(
            repository.release(&scope, token).await,
            Err(StoreError::LeaseLost)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn inbox_owner_cannot_be_moved_to_a_follower_or_renewed_after_expiry() {
        let store = Arc::new(MemoryStore::default());
        let inbox = crate::inbox::Inbox::new(store.clone(), Default::default()).unwrap();
        let scope = Scope::private(BotId(1), UserId(9));
        for id in ["head", "follower"] {
            inbox.ingest(internal_event(&scope, id)).await.unwrap();
        }
        let old = inbox
            .claim(&scope, Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        let observed = store
            .load_inboxes(std::slice::from_ref(&scope))
            .await
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        let expected = observed.control;
        let mut next = observed.inbox;
        let mut moved = next.clone();
        // Bypass pop_head to propose moving a still-leased head.
        moved.queue.pop_front();
        assert!(matches!(
            store
                .compare_exchange_inbox(&scope, expected, &moved, None)
                .await,
            Err(StoreError::Invalid(_))
        ));

        let expiry = expected.inbox.lease.unwrap().expires_at_ms;
        let deadline = store
            .clock
            .instant_at_ms(expiry)
            .unwrap()
            .max(inbox.lease_deadline(expiry).unwrap());
        tokio::time::advance(deadline.saturating_duration_since(Instant::now())).await;
        next.lease.as_mut().unwrap().expires_at_ms += 5_000;
        assert_eq!(
            store.compare_exchange_inbox_mut(&scope, expected, &mut next, None),
            Err(StoreError::LeaseLost)
        );
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(expected));
        let fresh = inbox
            .claim(&scope, Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(inbox.complete(&old).await, Err(StoreError::LeaseLost));
        inbox.complete(&fresh).await.unwrap();
        let current = inbox.inspect(&scope).await.unwrap();
        assert_eq!(current.queue[0].envelope.id.0, "follower");
    }

    #[tokio::test]
    async fn noncanonical_expected_control_cannot_replace_a_live_render_lease() {
        let scope = Scope::private(BotId(1), UserId(3));
        let store = MemoryStore::default();
        let now = store.clock.now();
        let current = Record {
            fence: 1,
            lease: Some(Lease {
                token: LeaseToken {
                    owner: Uuid::new_v4(),
                    fence: 1,
                },
                expires_at_ms: now + 5_000,
            }),
            ..Record::default()
        };
        assert!(
            store
                .compare_exchange(&scope, None, &current, None)
                .await
                .unwrap()
        );
        let current = current.control();
        let mut wrong = current;
        wrong.lease.as_mut().unwrap().token.fence = 7;
        let next = RecordControl {
            version: 1,
            fence: 2,
            lease: Some(Lease {
                token: LeaseToken {
                    owner: Uuid::new_v4(),
                    fence: 2,
                },
                expires_at_ms: now + 10_000,
            }),
            ..current
        };
        assert!(matches!(
            store
                .compare_exchange_lease(&scope, wrong, next, None)
                .await,
            Err(StoreError::Invalid(_))
        ));
        assert_eq!(store.load_control(&scope).await.unwrap(), Some(current));
    }

    #[tokio::test(start_paused = true)]
    async fn pinned_memory_bodies_survive_independent_writes() {
        let store = MemoryStore::default();
        let scope = Scope::private(BotId(1), UserId(2));
        let base = store.clock.now();
        let inbox_lease = Lease {
            token: LeaseToken {
                owner: Uuid::from_u128(1),
                fence: 1,
            },
            expires_at_ms: base + 10,
        };
        let initial = Record {
            inbox: Partition {
                fence: 1,
                lease: Some(inbox_lease),
                next_sequence: 1,
                head_attempts: 1,
                queue: VecDeque::from([Entry::pending(
                    0,
                    internal_event(&scope, "pinned-memory-event"),
                    None,
                )]),
                ..Partition::default()
            },
            ..Record::default()
        };
        assert!(
            store
                .compare_exchange(&scope, None, &initial, None)
                .await
                .unwrap()
        );
        let pinned = store.pin(&scope).unwrap().unwrap();

        let render = RecordControl {
            version: 1,
            fence: 1,
            lease: Some(Lease {
                token: LeaseToken {
                    owner: Uuid::from_u128(2),
                    fence: 1,
                },
                expires_at_ms: base + 30,
            }),
            ..pinned.control
        };
        assert!(
            store
                .compare_exchange_lease(&scope, pinned.control, render, None)
                .await
                .unwrap()
        );
        let renewed = RecordControl {
            version: 2,
            inbox: InboxControl {
                lease: Some(Lease {
                    expires_at_ms: base + 20,
                    ..inbox_lease
                }),
                ..render.inbox
            },
            ..render
        };
        assert!(
            store
                .compare_exchange_lease(&scope, render, renewed, None)
                .await
                .unwrap()
        );

        {
            let guard = store.lock().unwrap();
            let current = &guard.get(&scope).unwrap().record;
            assert!(Arc::ptr_eq(&current.state, &pinned.state));
            assert!(Arc::ptr_eq(&current.inbox, &pinned.inbox));
            assert!(Arc::ptr_eq(&current.handoff, &pinned.handoff));
        }
        let owned = store.load(&scope).await.unwrap().unwrap();
        assert_eq!(owned.lease, render.lease);
        assert_eq!(owned.inbox.lease, renewed.inbox.lease);
        assert_eq!(pinned.view().inbox.lease, Some(inbox_lease));
        let early = store.scan_ready(None, base + 10, 1).await.unwrap();
        assert_eq!(early.next_due_ms(), Some(base + 20));
        assert!(early.into_parts().0.is_empty());
        let (ready, _) = store
            .scan_ready(None, base + 20, 1)
            .await
            .unwrap()
            .into_parts();
        assert_eq!(ready.as_slice(), std::slice::from_ref(&scope));

        let mut state = StateRow {
            control: RecordControl {
                version: 3,
                state_revision: 1,
                ..renewed
            },
            state: State::default(),
        };
        state
            .state
            .data
            .insert("test".into(), serde_json::Value::Bool(true));
        assert!(
            store
                .compare_exchange_state(&scope, renewed, &state, None, None)
                .await
                .unwrap()
        );
        let state_after_write = {
            let guard = store.lock().unwrap();
            let current = &guard.get(&scope).unwrap().record;
            assert!(!Arc::ptr_eq(&current.state, &pinned.state));
            assert!(Arc::ptr_eq(&current.inbox, &pinned.inbox));
            assert!(Arc::ptr_eq(&current.handoff, &pinned.handoff));
            Arc::clone(&current.state)
        };

        let mut inbox = store
            .load_inboxes(std::slice::from_ref(&scope))
            .await
            .unwrap()
            .pop()
            .unwrap()
            .unwrap()
            .inbox;
        inbox.queue[0].not_before_ms = base + 40;
        assert!(
            !store
                .compare_exchange_inbox_mut(&scope, renewed, &mut inbox, None)
                .unwrap()
        );
        assert_eq!(inbox.queue[0].not_before_ms, base + 40);
        let (ready, _) = store
            .scan_ready(None, base + 20, 1)
            .await
            .unwrap()
            .into_parts();
        assert_eq!(ready.as_slice(), std::slice::from_ref(&scope));
        assert!(
            store
                .compare_exchange_inbox_mut(&scope, state.control, &mut inbox, None)
                .unwrap()
        );
        let (early, _) = store
            .scan_ready(None, base + 20, 1)
            .await
            .unwrap()
            .into_parts();
        assert!(early.is_empty());
        let (ready, _) = store
            .scan_ready(None, base + 40, 1)
            .await
            .unwrap()
            .into_parts();
        assert_eq!(ready.as_slice(), std::slice::from_ref(&scope));
        let guard = store.lock().unwrap();
        let current = &guard.get(&scope).unwrap().record;
        assert!(Arc::ptr_eq(&current.state, &state_after_write));
        assert!(!Arc::ptr_eq(&current.inbox, &pinned.inbox));
        assert!(Arc::ptr_eq(&current.handoff, &pinned.handoff));
        assert_eq!(pinned.view().inbox.queue[0].not_before_ms, 0);
    }
}
