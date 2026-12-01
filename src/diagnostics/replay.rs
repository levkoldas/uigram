use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fmt,
    sync::Arc,
    time::Duration,
};

use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, SeqAccess, Visitor},
};
use tokio_util::sync::CancellationToken;

use super::{Error, RecordReport, inspect_record_view};
use crate::{
    codec::RejectExtra,
    engine::Engine,
    event::{Envelope, EventId, EventKind},
    inbox::{
        Admission, Entry, EntryStatus, Inbox, InboxConfig, ReceiptOutcome, validate_submission,
    },
    model::Scope,
    runtime::{Pipeline, Runtime, RuntimeConfig},
    simulation::{CallKind, SimulatedTransport},
    store::{InboxView, MemoryStore, PayloadSizeError, StoreError, inbox_event_size},
};

const MAX_SCOPES: usize = 1024;

#[derive(Debug, Clone)]
pub struct ReplayConfig {
    /// Cumulative submissions, including duplicates, and queue capacity per scope.
    pub max_events: usize,
    /// Maximum submitted scopes and maximum scopes shown in a snapshot.
    pub max_scopes: usize,
    /// Cumulative serialized input, including duplicate submissions.
    pub max_input_bytes: usize,
    /// Combined budget for simulated render calls and callback acknowledgements.
    pub max_calls: usize,
    /// Queue and pending detail limits, applied separately per reported scope.
    pub detail_limit: usize,
    /// Maximum time to drain currently runnable work, not a promise that future
    /// retries, held events or scheduled jobs have completed.
    pub drain_timeout: Duration,
    pub replay_safe_sends: bool,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            max_events: 1024,
            max_scopes: 128,
            max_input_bytes: 4 * 1024 * 1024,
            max_calls: 4096,
            detail_limit: 128,
            drain_timeout: Duration::from_secs(5),
            replay_safe_sends: true,
        }
    }
}

impl ReplayConfig {
    fn validate(&self) -> Result<(), Error> {
        if !(1..=4096).contains(&self.max_events)
            || !(1..=MAX_SCOPES).contains(&self.max_scopes)
            || !(1..=64 * 1024 * 1024).contains(&self.max_input_bytes)
            || !(1..=65536).contains(&self.max_calls)
            || !(1..=4096).contains(&self.detail_limit)
            || self.drain_timeout.is_zero()
            || self.drain_timeout > Duration::from_secs(60)
        {
            return Err(Error::Configuration);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum EventOutcome {
    Completed,
    Discarded,
    /// Queued with ready status; a retry deadline, lease or earlier event can still block it.
    Ready,
    Held,
    /// No queue entry or receipt can be attributed to this admission in the snapshot.
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AdmissionReport {
    pub input_index: usize,
    pub scope_index: Option<usize>,
    /// The submitted input's kind, even when it lost deduplication to another payload.
    pub kind: EventKind,
    pub duplicate: bool,
    /// The outcome retained for the exact occurrence this input was admitted for.
    pub outcome: EventOutcome,
    /// Sequence of the matching queued row in this scope's displayed details, if shown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_sequence: Option<u64>,
    /// Latest accepted input for this visible scope and event ID, if it is later than this input.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub readmitted_at_input_index: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ScopeReport {
    /// Index within this report only. No Telegram identity or viewport name is exported.
    pub index: usize,
    pub record: RecordReport,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum CallOperation {
    Send,
    Edit,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CallReport {
    pub scope_index: Option<usize>,
    pub kind: CallOperation,
}

/// Redacted replay state, independent of runtime counters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReplaySnapshot {
    /// Unix milliseconds used to evaluate deadlines in every inspected record.
    pub captured_at_ms: u64,
    /// Cumulative submissions, in input order.
    pub admissions: Vec<AdmissionReport>,
    /// Cumulative simulated render attempts, in dispatch order.
    pub calls: Vec<CallReport>,
    pub scopes: Vec<ScopeReport>,
    pub scopes_truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReplayReport {
    #[serde(flatten)]
    pub snapshot: ReplaySnapshot,
    /// Runtime counters describe this run only.
    pub completed: u64,
    pub retried: u64,
    pub held: u64,
    pub panicked: u64,
    pub storage_errors: u64,
    pub interrupted: usize,
    pub ready_work_drained: bool,
}

struct Input {
    scope_slot: usize,
    event_slot: usize,
    occurrence_slot: usize,
    kind: EventKind,
    duplicate: bool,
}

struct ScopeInputs {
    slot: usize,
    events: HashMap<EventId, usize>,
}

// (scope slot, sequence, event slot): a reset may reuse a sequence for another ID.
type OccurrenceSlots = BTreeMap<(usize, u64, usize), usize>;

#[derive(Clone, Copy)]
struct TrackedOutcome {
    outcome: EventOutcome,
    queued_sequence: Option<u64>,
}

impl TrackedOutcome {
    const UNKNOWN: Self = Self {
        outcome: EventOutcome::Unknown,
        queued_sequence: None,
    };

    fn queued(entry: &Entry, visible: bool) -> Self {
        Self {
            outcome: match entry.status {
                EntryStatus::Ready => EventOutcome::Ready,
                EntryStatus::Held => EventOutcome::Held,
            },
            queued_sequence: visible.then_some(entry.sequence),
        }
    }

    fn settled(receipt: ReceiptOutcome) -> Self {
        Self {
            outcome: match receipt {
                ReceiptOutcome::Completed => EventOutcome::Completed,
                ReceiptOutcome::Discarded => EventOutcome::Discarded,
            },
            queued_sequence: None,
        }
    }
}

/// Advance a lower-bound cursor through a gapped deque. Expanding the search
/// from the previous position skips long untracked spans; nearby targets need
/// only a few probes. The target never exceeds the last sequence.
fn advance_sequence(rows: &VecDeque<Entry>, position: usize, sequence: u64) -> usize {
    if rows[position].sequence >= sequence {
        return position;
    }
    let remaining = rows.len() - 1 - position;
    let mut low = position + 1;
    let mut step = 1usize;
    while step < remaining && rows[position + step].sequence < sequence {
        low = position + step + 1;
        step = step.saturating_mul(2);
    }
    let mut high = position + step.min(remaining);
    while low < high {
        let middle = low + (high - low) / 2;
        if rows[middle].sequence < sequence {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

impl ScopeInputs {
    fn correlate(
        &self,
        inbox: InboxView<'_>,
        detail_limit: usize,
        occurrences: &OccurrenceSlots,
        outcomes: &mut [TrackedOutcome],
    ) {
        if let Some((first, last)) = inbox.queue.front().zip(inbox.queue.back()) {
            let (first, last) = (first.sequence, last.sequence);
            // Strictly ordered sequences fill the span exactly when these agree.
            let contiguous = last - first == (inbox.queue.len() - 1) as u64;
            let mut position = 0;
            self.correlate_sequences(
                (first, last),
                |sequence| {
                    position = if contiguous {
                        (sequence - first) as usize
                    } else {
                        advance_sequence(inbox.queue, position, sequence)
                    };
                    let entry = &inbox.queue[position];
                    (entry.sequence == sequence).then(|| {
                        (
                            &entry.envelope.id,
                            TrackedOutcome::queued(entry, position < detail_limit),
                        )
                    })
                },
                occurrences,
                outcomes,
            );
        }
        if let Some((first, last)) = inbox.receipts.front().zip(inbox.receipts.back()) {
            self.correlate_sequences(
                (first.sequence, last.sequence),
                |sequence| {
                    inbox
                        .receipts
                        .get_sequence(sequence)
                        .map(|receipt| (&receipt.id, TrackedOutcome::settled(receipt.outcome)))
                },
                occurrences,
                outcomes,
            );
        }
    }

    fn correlate_sequences<'a>(
        &self,
        (first, last): (u64, u64),
        mut find: impl FnMut(u64) -> Option<(&'a EventId, TrackedOutcome)>,
        occurrences: &OccurrenceSlots,
        outcomes: &mut [TrackedOutcome],
    ) {
        // Only inspect tracked sequences in the retained range.
        let mut previous = None;
        let mut matched = None;
        for (&(_, sequence, event_slot), &occurrence_slot) in
            occurrences.range((self.slot, first, 0)..=(self.slot, last, usize::MAX))
        {
            if previous != Some(sequence) {
                matched = find(sequence)
                    .and_then(|(id, outcome)| self.events.get(id).map(|&slot| (slot, outcome)));
                previous = Some(sequence);
            }
            if let Some((slot, outcome)) = matched
                && slot == event_slot
            {
                outcomes[occurrence_slot] = outcome;
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(transparent)]
struct EventObject(#[serde(deserialize_with = "crate::model::deserialize_tagged_map")] Envelope);

struct EventArray<'a> {
    remaining_events: usize,
    remaining_bytes: usize,
    overflow: &'a mut bool,
}

impl<'de> Visitor<'de> for EventArray<'_> {
    type Value = Vec<Envelope>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an array of normalized envelope objects")
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut events = Vec::new();
        while events.len() < self.remaining_events && self.remaining_bytes != 0 {
            let Some(EventObject(event)) = seq.next_element()? else {
                return Ok(events);
            };
            validate_submission(&event).map_err(<A::Error as de::Error>::custom)?;
            self.remaining_bytes -= input_size(&event, self.remaining_bytes).map_err(|error| {
                *self.overflow = error == Error::Capacity;
                <A::Error as de::Error>::custom(error)
            })?;
            events.push(event);
        }
        // No item can fit once the count or compact-byte budget is exhausted.
        let _ = seq.next_element_seed(RejectExtra(Some(self.overflow)))?;
        Ok(events)
    }
}

fn input_size(envelope: &Envelope, limit: usize) -> Result<usize, Error> {
    inbox_event_size(envelope, limit).map_err(|error| match error {
        PayloadSizeError::TooLarge => Error::Capacity,
        PayloadSizeError::TooDeep | PayloadSizeError::Encoding => Error::Invalid,
    })
}

/// An isolated memory repository and simulated transport, with the production
/// inbox and runtime. Inject the supplied engine into application handlers.
/// Arbitrary application code is not sandboxed: replace its other IO clients too.
pub struct Replay {
    config: ReplayConfig,
    store: Arc<MemoryStore>,
    transport: Arc<SimulatedTransport>,
    inbox: Inbox,
    inputs: Vec<Input>,
    scope_inputs: HashMap<Scope, ScopeInputs>,
    latest_acceptances: Vec<Option<usize>>,
    occurrences: OccurrenceSlots,
    occurrence_starts: Vec<usize>,
    input_bytes: usize,
}

impl Replay {
    pub fn new(config: ReplayConfig) -> Result<Self, Error> {
        config.validate()?;
        let store = Arc::new(MemoryStore::default());
        let transport = Arc::new(
            SimulatedTransport::bounded(config.replay_safe_sends, config.max_calls)
                .map_err(|_| Error::Configuration)?,
        );
        let inbox = Inbox::new(
            store.clone(),
            InboxConfig {
                capacity_per_scope: config.max_events,
                max_event_bytes: config.max_input_bytes,
                receipt_capacity: config.max_events,
                ..Default::default()
            },
        )
        .map_err(|_| Error::Configuration)?;
        Ok(Self {
            config,
            store,
            transport,
            inbox,
            inputs: Vec::new(),
            scope_inputs: HashMap::new(),
            latest_acceptances: Vec::new(),
            occurrences: BTreeMap::new(),
            occurrence_starts: Vec::new(),
            input_bytes: 0,
        })
    }

    /// Also usable to prepare initial application state/screens through real transitions.
    pub fn engine(&self) -> Engine {
        Engine::new(self.store.clone(), self.transport.clone())
    }

    /// Configure fault injection, model an external deletion, or inspect actual
    /// simulated content explicitly. Those observations contain original content.
    pub fn transport(&self) -> &Arc<SimulatedTransport> {
        &self.transport
    }

    /// Explicit local recovery (e.g. resolve_held). Direct admission through this
    /// reference bypasses fixture-wide event, byte, and scope accounting;
    /// use [`Self::submit`] to track an input in the report. Direct record edits
    /// must not reuse a tracked event ID and sequence together without a new
    /// accepted submission through this replay; inspection cannot distinguish
    /// a replacement with the same identity.
    pub fn inbox(&self) -> &Inbox {
        &self.inbox
    }

    /// Decode a bounded JSON array of normalized envelope objects. This is not a raw
    /// Telegram capture parser and does not upgrade historical event classifications.
    /// This checks both source bytes and the total compact, durable envelope
    /// sizes against the remaining byte budget, without consuming it. It also
    /// checks the remaining event count but does not reserve queue or scope space.
    /// Once an additional array item starts after either budget is exhausted,
    /// capacity takes precedence over errors in that item or later input.
    pub fn decode_events(&self, bytes: &[u8]) -> Result<Vec<Envelope>, Error> {
        let remaining_bytes = self.config.max_input_bytes - self.input_bytes;
        if bytes.len() > remaining_bytes {
            return Err(Error::Capacity);
        }
        let mut overflow = false;
        let mut de = serde_json::Deserializer::from_slice(bytes);
        let events = de
            .deserialize_seq(EventArray {
                remaining_events: self.config.max_events - self.inputs.len(),
                remaining_bytes,
                overflow: &mut overflow,
            })
            .map_err(|_| {
                if overflow {
                    Error::Capacity
                } else {
                    Error::Invalid
                }
            })?;
        de.end().map_err(|_| Error::Invalid)?;
        Ok(events)
    }

    pub async fn submit(&mut self, envelope: Envelope) -> Result<Admission, Error> {
        let remaining_bytes = self.config.max_input_bytes - self.input_bytes;
        if self.inputs.len() >= self.config.max_events || remaining_bytes == 0 {
            return Err(Error::Capacity);
        }
        validate_submission(&envelope).map_err(|_| Error::Invalid)?;
        let next_scope_slot = self.scope_inputs.len();
        let scope_inputs = self.scope_inputs.get_mut(&envelope.scope);
        if scope_inputs.is_none() && next_scope_slot >= self.config.max_scopes {
            return Err(Error::Capacity);
        }
        // The cumulative remaining budget is at most the inbox's per-event bound.
        let bytes = input_size(&envelope, remaining_bytes)?;
        let existing_event_slot = scope_inputs
            .as_ref()
            .and_then(|scope| scope.events.get(&envelope.id).copied());
        let new_scope = scope_inputs.is_none().then(|| envelope.scope.clone());
        let new_id = existing_event_slot.is_none().then(|| envelope.id.clone());
        let kind = envelope.event.kind();
        let (admission, sequence) = self
            .inbox
            .ingest_prechecked_with_sequence(envelope, None)
            .await
            .map_err(|error| match error {
                StoreError::Capacity | StoreError::RecordCapacity => Error::Capacity,
                _ => Error::Storage,
            })?;
        let duplicate = admission == Admission::Duplicate;
        let input_index = self.inputs.len();
        let event_slot = existing_event_slot.unwrap_or_else(|| {
            let slot = self.latest_acceptances.len();
            self.latest_acceptances.push(None);
            slot
        });
        if !duplicate {
            self.latest_acceptances[event_slot] = Some(input_index);
        }
        let scope_slot = match scope_inputs {
            Some(scope) => {
                if let Some(id) = new_id {
                    scope.events.insert(id, event_slot);
                }
                scope.slot
            }
            None => {
                self.scope_inputs.insert(
                    new_scope.expect("first input in scope"),
                    ScopeInputs {
                        slot: next_scope_slot,
                        events: HashMap::from([(
                            new_id.expect("first event in scope"),
                            event_slot,
                        )]),
                    },
                );
                next_scope_slot
            }
        };
        let occurrence_slot = *self
            .occurrences
            .entry((scope_slot, sequence, event_slot))
            .or_insert_with(|| {
                let slot = self.occurrence_starts.len();
                self.occurrence_starts.push(input_index);
                slot
            });
        // An accepted reuse of the exact key starts a new incarnation.
        if !duplicate {
            self.occurrence_starts[occurrence_slot] = input_index;
        }
        self.inputs.push(Input {
            scope_slot,
            event_slot,
            occurrence_slot,
            kind,
            duplicate,
        });
        self.input_bytes += bytes;
        Ok(admission)
    }

    /// Drain ready work through the supplied real pipeline. One worker keeps
    /// handler execution serial; runtime priority and per-scope FIFO rules
    /// still apply. Future work is reported, not
    /// silently skipped or artificially made due. May be called again after recovery.
    pub async fn run(&mut self, pipeline: Pipeline) -> Result<ReplayReport, Error> {
        let runtime = Runtime::new(
            self.inbox.clone(),
            pipeline,
            RuntimeConfig {
                workers: 1,
                ready_capacity: 64,
                max_attempts: 4,
                handler_timeout: self.config.drain_timeout,
                shutdown_grace: self.config.drain_timeout,
                poll_interval: Duration::from_millis(1),
                ..Default::default()
            },
        )
        .map_err(|_| Error::Configuration)?;
        let health = runtime.ingress();
        let stop = CancellationToken::new();
        stop.cancel();
        let shutdown = runtime.run(stop).await.map_err(|_| Error::Storage)?;
        let health = health.health();
        Ok(ReplayReport {
            snapshot: self.snapshot()?,
            completed: health.completed,
            retried: health.retried,
            held: health.held,
            panicked: health.panicked,
            storage_errors: health.storage_errors,
            interrupted: shutdown.interrupted,
            ready_work_drained: shutdown.ready_work_drained,
        })
    }

    /// Inspect admissions, simulated calls and per-scope state without running
    /// handlers, draining work or modifying the harness. Scope records come
    /// from one store snapshot; simulated calls are inspected separately.
    pub fn snapshot(&self) -> Result<ReplaySnapshot, Error> {
        let (records, scopes_truncated) = self
            .store
            .scan_records(self.config.max_scopes)
            .map_err(|_| Error::Storage)?;
        let now = self.inbox.now();
        // An empty count is already a complete call snapshot. Otherwise,
        // index the pinned page outside the simulator lock before projecting
        // one view of the call history.
        let calls = if self.transport.call_count().map_err(|_| Error::Transport)? == 0 {
            Vec::new()
        } else {
            let scope_indices: HashMap<_, _> = records
                .iter()
                .enumerate()
                .map(|(index, row)| (row.scope.as_ref(), index))
                .collect();
            self.transport
                .inspect_calls(|calls| {
                    calls
                        .iter()
                        .map(|call| CallReport {
                            scope_index: scope_indices.get(&call.scope).copied(),
                            kind: match call.kind {
                                CallKind::Send => CallOperation::Send,
                                CallKind::Edit => CallOperation::Edit,
                                CallKind::Delete => CallOperation::Delete,
                            },
                        })
                        .collect()
                })
                .map_err(|_| Error::Transport)?
        };
        // Report order comes from the store, not from first admission. A
        // submitted scope can be absent from a truncated page.
        let mut report_indices = vec![None; self.scope_inputs.len()];
        let mut outcomes = vec![TrackedOutcome::UNKNOWN; self.occurrence_starts.len()];
        let mut scopes = Vec::with_capacity(records.len());
        for (index, row) in records.into_iter().enumerate() {
            let view = row.record.view();
            if let Some(inputs) = self.scope_inputs.get(row.scope.as_ref()) {
                report_indices[inputs.slot] = Some(index);
                inputs.correlate(
                    view.inbox,
                    self.config.detail_limit,
                    &self.occurrences,
                    &mut outcomes,
                );
            }
            let record = inspect_record_view(view, now, self.config.detail_limit)?;
            scopes.push(ScopeReport { index, record });
        }
        let admissions = self
            .inputs
            .iter()
            .enumerate()
            .map(|(input_index, input)| {
                let scope_index = report_indices[input.scope_slot];
                let readmitted_at_input_index = self.latest_acceptances[input.event_slot]
                    .filter(|&accepted| scope_index.is_some() && input_index < accepted);
                let tracked = if input_index >= self.occurrence_starts[input.occurrence_slot] {
                    outcomes[input.occurrence_slot]
                } else {
                    TrackedOutcome::UNKNOWN
                };
                AdmissionReport {
                    input_index,
                    scope_index,
                    kind: input.kind,
                    duplicate: input.duplicate,
                    outcome: tracked.outcome,
                    queued_sequence: tracked.queued_sequence,
                    readmitted_at_input_index,
                }
            })
            .collect();
        Ok(ReplaySnapshot {
            captured_at_ms: now,
            admissions,
            calls,
            scopes,
            scopes_truncated,
        })
    }
}
