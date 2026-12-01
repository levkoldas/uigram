//! Redacted render plans, stored-state inspection, and offline event replay.

use std::io::{self, Write};

use serde::Serialize;

use crate::{
    codec::LimitExceeded,
    event::EventKind,
    inbox::EntryStatus,
    model::{Message, ObservedMessage, RemoteMessage, Scope, Screen, Target},
    plan::{Action, ActionReason, EditKind, PlanError, PlanStep, reconcile_validated},
    rate::Deadline,
    store::{DeliveryState, PendingOperation, Record, RecordView},
    transport::Transport,
};

#[cfg(feature = "redb")]
mod held;
#[cfg(feature = "redb")]
pub use held::{HeldInspectError, write_held_redb};
mod replay;
pub use replay::{
    AdmissionReport, CallOperation, CallReport, EventOutcome, Replay, ReplayConfig, ReplayReport,
    ReplaySnapshot, ScopeReport,
};
mod visual;
pub use visual::{encode_replay_html, write_replay_html};

/// Diagnostic failures deliberately contain no source payload, key or error text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("diagnostic bounds must be positive and within supported limits")]
    Configuration,
    #[error("diagnostic input or output exceeds its configured budget")]
    Capacity,
    #[error("invalid diagnostic input")]
    Invalid,
    #[error("planner rejected a duplicate observed message key")]
    DuplicateObservedKey,
    #[error("planner cannot replace or move a retained or imported message")]
    RetainedWouldMove,
    #[error("planner cannot change an immutable message")]
    Immutable,
    #[error("planner rejected observed message identities or import constraints")]
    Adoption,
    #[error("transport rejected the proposed plan; inspect its capabilities and context")]
    Transport,
    #[error("replay storage operation failed")]
    Storage,
}

/// A report writer failure without serializer or destination error text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum WriteError {
    #[error("diagnostic output exceeds its configured budget")]
    Capacity,
    #[error("could not serialize diagnostic report")]
    Serialize,
    #[error("could not write diagnostic report: {0}")]
    Destination(io::ErrorKind),
}

impl WriteError {
    fn from_io(error: io::Error) -> Self {
        if error
            .get_ref()
            .is_some_and(|cause| cause.is::<LimitExceeded>())
        {
            Self::Capacity
        } else {
            Self::Destination(error.kind())
        }
    }
}

impl From<PlanError> for Error {
    fn from(error: PlanError) -> Self {
        match error {
            PlanError::Adoption(_) => Self::Adoption,
            PlanError::Invalid(_) | PlanError::UnsendableLocation { .. } => Self::Invalid,
            PlanError::DuplicateObservedKey(_) => Self::DuplicateObservedKey,
            PlanError::RetainedWouldMove(_) => Self::RetainedWouldMove,
            PlanError::Immutable(_) => Self::Immutable,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum OperationKind {
    Send,
    Edit(EditKind),
    Delete,
    Adopt,
}

impl OperationKind {
    fn from_action(action: &Action) -> Self {
        match action {
            Action::Send { .. } => Self::Send,
            Action::Edit { kind, .. } => Self::Edit(*kind),
            Action::Delete { .. } => Self::Delete,
            Action::Adopt { .. } => Self::Adopt,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExplainedOperation {
    pub kind: OperationKind,
    /// Zero-based position in the supplied observed snapshot, if applicable.
    pub observed_index: Option<usize>,
    /// Zero-based position in the proposed screen, if applicable.
    pub desired_index: Option<usize>,
    /// Framework-generated explanation; it contains no application text.
    pub reason: ActionReason,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PlanPreview {
    /// Planned transport operations, before retries or adapter-side batching.
    pub network_operations: usize,
    pub operations: Vec<ExplainedOperation>,
    /// Existing desired components requiring no network or local policy operation.
    pub unchanged: Vec<usize>,
    /// Observed messages absent from the desired screen but retained by policy.
    pub retained: Vec<usize>,
}

#[derive(Debug, Clone, Copy)]
pub struct PreviewLimits {
    pub max_messages: usize,
    /// Each of the observed and desired inputs must fit this serialized budget.
    pub max_input_bytes: usize,
}

impl Default for PreviewLimits {
    fn default() -> Self {
        Self {
            max_messages: 128,
            max_input_bytes: 4 * 1024 * 1024,
        }
    }
}

/// Preview reconciliation against an explicit snapshot without applying it. Both
/// model/context validation and the selected transport's synchronous capability
/// validation run. This does not simulate navigation or settle pending work.
pub fn explain_plan(
    scope: &Scope,
    observed: &[ObservedMessage],
    desired: &Screen,
    transport: &dyn Transport,
    limits: PreviewLimits,
) -> Result<PlanPreview, Error> {
    if limits.max_messages == 0
        || limits.max_messages > 4096
        || limits.max_input_bytes == 0
        || limits.max_input_bytes > 64 * 1024 * 1024
    {
        return Err(Error::Configuration);
    }
    if observed.len() > limits.max_messages || desired.messages.len() > limits.max_messages {
        return Err(Error::Capacity);
    }
    crate::codec::check_size(&observed, limits.max_input_bytes).map_err(|_| Error::Capacity)?;
    crate::codec::check_size(desired, limits.max_input_bytes).map_err(|_| Error::Capacity)?;
    scope.validate().map_err(|_| Error::Invalid)?;
    let protocol = transport.media_protocol();
    for observed in observed {
        match (
            &scope.target,
            &observed.remote,
            &observed.message.options.ephemeral,
        ) {
            (Target::Chat { .. }, RemoteMessage::Chat(id), None) if id.0 > 0 => {}
            (Target::Chat { .. }, RemoteMessage::Ephemeral { id, receiver }, Some(options))
                if id.0 > 0 && *receiver == options.receiver => {}
            (Target::Inline { id }, RemoteMessage::Inline(remote), None) if id == remote => {}
            _ => return Err(Error::Invalid),
        }
        if let Some(protocol) = protocol
            && (observed
                .widget
                .as_ref()
                .is_some_and(|id| id.protocol() != protocol)
                || observed
                    .adopted
                    .as_ref()
                    .is_some_and(|proof| proof.protocol() != protocol))
        {
            return Err(Error::Transport);
        }
    }
    // Validate unchanged messages as well: a no-op plan must not hide bad input.
    let validate_context = |message: &Message| {
        if let Some(options) = &message.options.ephemeral
            && (options.receiver.0 <= 0
                || scope.owner.is_some_and(|owner| owner != options.receiver))
        {
            return Err(Error::Invalid);
        }
        message.validate_context(scope).map_err(|_| Error::Invalid)
    };
    for old in observed {
        old.message.validate().map_err(|_| Error::Invalid)?;
        validate_context(&old.message)?;
    }
    desired.validate().map_err(|_| Error::Invalid)?;
    for message in &desired.messages {
        validate_context(message)?;
    }
    let mut preview = PlanPreview {
        network_operations: 0,
        operations: Vec::new(),
        unchanged: Vec::new(),
        retained: Vec::new(),
    };
    let plan = reconcile_validated(
        observed,
        desired,
        Some(&mut |step| match step {
            PlanStep::Action {
                planned,
                observed,
                desired,
            } => {
                let kind = OperationKind::from_action(&planned.action);
                preview.network_operations += usize::from(kind != OperationKind::Adopt);
                preview.operations.push(ExplainedOperation {
                    kind,
                    observed_index: observed,
                    desired_index: desired,
                    reason: planned.reason,
                });
            }
            PlanStep::Unchanged(index) => preview.unchanged.push(index),
            PlanStep::Retained(index) => preview.retained.push(index),
        }),
    )?;
    transport
        .validate(scope, plan.action_batch())
        .map_err(|_| Error::Transport)?;
    Ok(preview)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PendingReport {
    pub kind: OperationKind,
    pub delivery: DeliveryState,
    pub attempts: u32,
    /// The operation's own future retry deadline, independent of other delivery gates.
    pub not_before_ms: Option<Deadline>,
    pub has_error: bool,
}

/// Why the stored inbox head can or cannot be claimed at inspection time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "state")]
pub enum InboxHeadState {
    /// Passes the queue gates shown here; this is not a claim or a dispatch guarantee.
    Eligible,
    Held,
    Deferred {
        not_before_ms: u64,
    },
    Leased {
        expires_at_ms: u64,
    },
    HandoffFrozen,
    /// Discovery can remove this cancelled or superseded scheduled occurrence.
    InactiveJob,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct InboxHeadReport {
    pub sequence: u64,
    #[serde(flatten)]
    pub state: InboxHeadState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EventReport {
    pub sequence: u64,
    pub kind: EventKind,
    pub status: EntryStatus,
    pub attempts: u32,
    /// The entry's own future retry deadline, independent of FIFO and other claim gates.
    pub not_before_ms: Option<u64>,
    pub has_error: bool,
    /// Sequence of the current FIFO head for every non-head row, even if the head is eligible.
    pub waiting_for_head: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RecordReport {
    pub revision: u64,
    pub generation: u64,
    pub desired_messages: usize,
    pub observed_messages: usize,
    pub pending_total: usize,
    pub pending: Vec<PendingReport>,
    /// One-based journal position of the first `InFlight` or `Uncertain` send,
    /// including operations outside the displayed detail.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_unconfirmed_send_position: Option<usize>,
    /// Future bot-request cooldown recorded by this render journal, not the live shared deadline.
    pub recorded_render_cooldown_until_ms: Option<Deadline>,
    pub queued_total: usize,
    /// The current head and its eligibility, independent of queue detail truncation.
    pub inbox_head: Option<InboxHeadReport>,
    pub events: Vec<EventReport>,
    pub receipts: usize,
    pub jobs: usize,
    pub needs_reconcile: bool,
    /// Expiration from the inspected render lease, only while strictly in the future.
    pub render_lease_expires_at_ms: Option<u64>,
    pub inbox_lease_active: bool,
    /// The source is fenced by an outgoing handoff, including after installation.
    pub handoff_frozen: bool,
}

/// Inspect one already-loaded record. Limits apply separately to pending and
/// queued detail; totals always describe the entire record. No record is mutated.
pub fn inspect_record(
    record: &Record,
    now_ms: u64,
    detail_limit: usize,
) -> Result<RecordReport, Error> {
    inspect_record_view(record.view(), now_ms, detail_limit)
}

pub(super) fn inspect_record_view(
    record: RecordView<'_>,
    now_ms: u64,
    detail_limit: usize,
) -> Result<RecordReport, Error> {
    if detail_limit == 0 || detail_limit > 4096 {
        return Err(Error::Configuration);
    }
    let inbox = record.inbox;
    let handoff_frozen = record.handoff.is_frozen();
    let inbox_lease = inbox.lease.filter(|lease| lease.expires_at_ms > now_ms);
    let inbox_head = inbox.queue.front().map(|entry| {
        // Report the first gate in inbox claim order for this stored head.
        let state = if handoff_frozen {
            InboxHeadState::HandoffFrozen
        } else if let Some(lease) = inbox_lease {
            InboxHeadState::Leased {
                expires_at_ms: lease.expires_at_ms,
            }
        } else if !crate::scheduler::entry_active(inbox.jobs, entry) {
            InboxHeadState::InactiveJob
        } else if entry.status == EntryStatus::Held {
            InboxHeadState::Held
        } else if entry.not_before_ms > now_ms {
            InboxHeadState::Deferred {
                not_before_ms: entry.not_before_ms,
            }
        } else {
            InboxHeadState::Eligible
        };
        InboxHeadReport {
            sequence: entry.sequence,
            state,
        }
    });
    let head_sequence = inbox_head.map(|head| head.sequence);
    let events = inbox
        .queue
        .iter()
        .take(detail_limit)
        .enumerate()
        .map(|(position, entry)| EventReport {
            sequence: entry.sequence,
            kind: entry.envelope.event.kind(),
            status: entry.status.clone(),
            attempts: if position == 0 {
                inbox.head_attempts
            } else {
                0
            },
            not_before_ms: (entry.not_before_ms > now_ms).then_some(entry.not_before_ms),
            has_error: entry.last_error.is_some(),
            waiting_for_head: if position == 0 { None } else { head_sequence },
        })
        .collect();
    let needs_send_review = |operation: &PendingOperation| {
        matches!(
            operation.delivery,
            DeliveryState::InFlight | DeliveryState::Uncertain
        ) && matches!(operation.planned.action, Action::Send { .. })
    };
    let mut first_unconfirmed_send_position = None;
    let mut operations = record.state.pending.iter().enumerate();
    let pending = operations
        .by_ref()
        .take(detail_limit)
        .map(|(index, operation)| {
            if first_unconfirmed_send_position.is_none() && needs_send_review(operation) {
                first_unconfirmed_send_position = Some(index + 1);
            }
            PendingReport {
                kind: OperationKind::from_action(&operation.planned.action),
                delivery: operation.delivery,
                attempts: operation.attempts,
                not_before_ms: (operation.not_before_ms.as_millis() > u128::from(now_ms))
                    .then_some(operation.not_before_ms),
                has_error: operation.last_error.is_some(),
            }
        })
        .collect();
    let first_unconfirmed_send_position = first_unconfirmed_send_position.or_else(|| {
        operations
            .find(|(_, operation)| needs_send_review(operation))
            .map(|(index, _)| index + 1)
    });
    Ok(RecordReport {
        revision: record.state_revision,
        generation: record.state.generation,
        desired_messages: record
            .state
            .desired
            .as_ref()
            .map_or(0, |s| s.messages.len()),
        observed_messages: record.state.observed.len(),
        pending_total: record.state.pending.len(),
        pending,
        first_unconfirmed_send_position,
        recorded_render_cooldown_until_ms: (record.state.cooldown_until.as_millis()
            > u128::from(now_ms))
        .then_some(record.state.cooldown_until),
        queued_total: inbox.queue.len(),
        inbox_head,
        events,
        receipts: inbox.receipts.len(),
        jobs: inbox.jobs.len(),
        needs_reconcile: record.state.needs_reconcile,
        render_lease_expires_at_ms: record
            .lease
            .map(|lease| lease.expires_at_ms)
            .filter(|expires_at_ms| *expires_at_ms > now_ms),
        inbox_lease_active: inbox_lease.is_some(),
        handoff_frozen,
    })
}

mod report {
    pub trait Sealed {}
}

/// A payload-free top-level diagnostics report accepted by [`encode_report`]
/// and [`write_report`]. External types cannot implement this trait.
pub trait Report: Serialize + report::Sealed {}

impl report::Sealed for PlanPreview {}
impl Report for PlanPreview {}
impl report::Sealed for RecordReport {}
impl Report for RecordReport {}
impl report::Sealed for ReplaySnapshot {}
impl Report for ReplaySnapshot {}
impl report::Sealed for ReplayReport {}
impl Report for ReplayReport {}

/// Encode a redacted diagnostics report with a serialized byte budget.
pub fn encode_report(report: &impl Report, max_bytes: usize) -> Result<Vec<u8>, Error> {
    crate::codec::encode_bounded(report, max_bytes).map_err(|_| Error::Capacity)
}

/// Write bounded JSON directly to a destination without a report-sized buffer.
/// Only the module's redacted top-level report types are accepted.
///
/// The budget counts bytes written by this call. An error may leave a prefix
/// in `output`. This does not flush.
pub fn write_report(
    report: &impl Report,
    output: &mut (impl Write + ?Sized),
    max_bytes: usize,
) -> Result<(), WriteError> {
    crate::codec::write_bounded(report, output, max_bytes).map_err(|error| {
        if error.is_io() {
            WriteError::from_io(error.into())
        } else {
            WriteError::Serialize
        }
    })
}
