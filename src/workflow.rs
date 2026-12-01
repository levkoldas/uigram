//! Resumable workflows. Persist data and decisions, never suspended futures.
use std::{borrow::Cow, collections::BTreeMap, sync::Arc, time::Duration};

use bytes::Bytes;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    codec::binary,
    engine::{Engine, EngineError, Transition},
    event::{Envelope, Event, EventId},
    inbox::{EventFence, RetrySchedule},
    lifecycle::handoff,
    model::{Scope, Screen},
    rate::Deadline,
    runtime::{Context, Handler, HandlerError},
    scheduler::{JobId, Mutation, Schedule},
    store::{ScopeSnapshot, State, StorageBudget, StoreError},
    time::Clock,
    transport::TransportError,
};

pub const TIMEOUT_EVENT: &str = "uigram.workflow.timeout";
const TIMEOUT_JOB_PREFIX: &str = "flow:";
pub(crate) const FEEDBACK_CHAR_LIMIT: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    Active,
    Complete,
    Cancelled,
    TimedOut,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StartPolicy {
    #[default]
    RejectActive,
    /// Start a fresh instance without decoding the previous workflow value.
    Replace,
    Resume,
}

#[derive(Debug, Clone, Default)]
pub struct StartOptions {
    pub policy: StartPolicy,
    pub timeout: Option<Duration>,
    pub expected_generation: Option<u64>,
}

/// Explicit destination and durable identity for a workflow migration handoff.
#[derive(Debug, Clone)]
pub struct HandoffOptions {
    pub id: crate::store::OperationId,
    pub protocol: crate::receipt::Protocol,
    pub destination: Scope,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Input,
    Back,
    Cancel,
    Timeout,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Save the previous state as a back-navigation checkpoint.
    Advance,
    /// Update the current step without adding a checkpoint.
    Stay,
    /// Persist the result and end the workflow.
    Complete,
}

#[derive(Debug, Error)]
pub enum WorkflowError {
    #[error(transparent)]
    Engine(#[from] EngineError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("invalid workflow definition: {0}")]
    Definition(String),
    #[error("invalid stored workflow: {0}")]
    Data(String),
    #[error("another workflow is active in this viewport")]
    Active,
    #[error("this workflow is not active in this viewport")]
    Inactive,
    #[error("workflow input belongs to another owner")]
    Owner,
    #[error("workflow input does not match the bound inbox event")]
    EventMismatch,
    #[error("callback workflow input requires a verified generation")]
    GenerationRequired,
    /// Keep a valid scheduled event pending when its scheduler's clock is ahead.
    #[error("workflow timer arrived before its deadline")]
    TimerNotDue(Deadline),
}

/// Pure definition: side effects belong in the engine's journal or an explicitly
/// idempotent application service. The state can be a serde enum with typed fields.
pub trait Workflow: Send + Sync {
    /// Durable data must round-trip through MessagePack, not just JSON. For
    /// JSON-specific types such as `RawValue`, store JSON text in a `String`
    /// when the exact original spelling matters.
    /// Use a tagged enum for nullable states that distinguish `Some(None)`
    /// or `Some(())` from `None`; MessagePack encodes those values identically.
    type Data: Serialize + DeserializeOwned + Send + Sync;
    /// Parsed input may borrow from the incoming event until `advance` returns.
    type Input<'event>;
    fn id(&self) -> &str;
    fn initial(&self) -> Result<Self::Data, WorkflowError>;
    fn parse<'event>(&self, event: &'event Event) -> Result<Self::Input<'event>, String>;
    /// Update the driver's working copy in place. On `Err`, the driver
    /// discards all changes and renders the previous state with the feedback.
    fn advance(&self, data: &mut Self::Data, input: Self::Input<'_>) -> Result<Decision, String>;
    /// Render the validated durable state, including any defaults applied by Serde.
    fn screen(
        &self,
        data: &Self::Data,
        status: Status,
        feedback: Option<&str>,
        generation: u64,
    ) -> Result<Screen, WorkflowError>;

    /// Check definition-specific invariants on new state and after deserialization.
    /// Back-navigation checkpoints always represent active state.
    fn validate_state(&self, _data: &Self::Data, _status: Status) -> Result<(), WorkflowError> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
#[doc(hidden)]
pub struct Stored<D = Bytes, H = Vec<Bytes>> {
    workflow: String,
    data: D,
    history: H,
    status: Status,
    expires_at_ms: Option<u64>,
    feedback: Option<String>,
    instance: Uuid,
}

type StoredRef<'a> = Stored<&'a Bytes, &'a [Bytes]>;
type Proposal<'a> = Stored<Cow<'a, Bytes>, ProposalHistory<'a>>;

enum ProposalFailure {
    Expired,
    Failed(WorkflowError),
}

impl From<WorkflowError> for ProposalFailure {
    fn from(error: WorkflowError) -> Self {
        Self::Failed(error)
    }
}

// Borrow retained history until the candidate is within budget and has a screen.
#[derive(Default)]
struct ProposalHistory<'a> {
    retained: &'a [Bytes],
    checkpoint: Option<&'a Bytes>,
}

impl Serialize for ProposalHistory<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.retained.iter().chain(self.checkpoint))
    }
}

// Measure the history's framing before the transformed checkpoint lengths are known.
struct EmptyCheckpoints(usize);

impl Serialize for EmptyCheckpoints {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(std::iter::repeat_n(&Bytes::new(), self.0))
    }
}

impl<D, H> Stored<D, H> {
    fn map_body<A, B>(self, map: impl FnOnce(D, H) -> (A, B)) -> Stored<A, B> {
        let (data, history) = map(self.data, self.history);
        Stored {
            workflow: self.workflow,
            data,
            history,
            status: self.status,
            expires_at_ms: self.expires_at_ms,
            feedback: self.feedback,
            instance: self.instance,
        }
    }

    fn expired_at(&self, now: u64) -> bool {
        self.expires_at_ms.is_some_and(|deadline| deadline <= now)
    }

    fn active_deadline(&self) -> Option<u64> {
        self.expires_at_ms.filter(|_| self.status == Status::Active)
    }

    fn time_out<W: Workflow>(&mut self, workflow: &W, data: &W::Data) -> Result<(), WorkflowError> {
        workflow.validate_state(data, Status::TimedOut)?;
        self.status = Status::TimedOut;
        self.feedback = None;
        Ok(())
    }

    fn timeout(&self, key: &str) -> Option<Schedule> {
        let deadline = self.active_deadline()?;
        Some(Schedule::once_with_token(
            JobId(format!("{TIMEOUT_JOB_PREFIX}{key}")),
            self.instance,
            TIMEOUT_EVENT.into(),
            serde_json::json!({"workflow": self.workflow, "instance": self.instance}),
            deadline,
        ))
    }
}

impl<'a> StoredRef<'a> {
    fn into_proposal(self, next: Option<Bytes>, checkpoint: bool) -> Proposal<'a> {
        self.map_body(|data, retained| {
            (
                next.map_or(Cow::Borrowed(data), Cow::Owned),
                ProposalHistory {
                    retained,
                    checkpoint: checkpoint.then_some(data),
                },
            )
        })
    }
}

impl Proposal<'_> {
    fn into_owned(self) -> Stored {
        self.map_body(|data, history| {
            let mut checkpoints = Vec::with_capacity(
                history.retained.len() + usize::from(history.checkpoint.is_some()),
            );
            checkpoints.extend_from_slice(history.retained);
            checkpoints.extend(history.checkpoint.cloned());
            (data.into_owned(), checkpoints)
        })
    }
}

impl Stored {
    fn borrow_body(&self) -> StoredRef<'_> {
        Stored {
            workflow: self.workflow.clone(),
            data: &self.data,
            history: &self.history,
            status: self.status,
            expires_at_ms: self.expires_at_ms,
            feedback: self.feedback.clone(),
            instance: self.instance,
        }
    }

    pub(crate) fn equivalent(&self, other: &Self) -> bool {
        self == other
    }

    pub(crate) fn valid_metadata(&self) -> bool {
        !self.workflow.is_empty()
            && self.workflow.len() <= 128
            && !self.instance.is_nil()
            && self.feedback.as_ref().is_none_or(|feedback| {
                self.status == Status::Active
                    && (feedback.len() <= FEEDBACK_CHAR_LIMIT
                        || feedback.chars().nth(FEEDBACK_CHAR_LIMIT).is_none())
            })
    }
}

#[derive(Debug, Clone)]
pub struct Snapshot<S> {
    pub data: S,
    pub status: Status,
    pub expires_at_ms: Option<u64>,
    pub history_depth: usize,
    pub feedback: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WorkflowConfig {
    /// One active workflow per scope/viewport using this application data key.
    pub key: String,
    /// Maximum number of back-navigation checkpoints to retain.
    pub history_limit: usize,
    /// Maximum serialized size of the stored workflow, including its history.
    pub max_bytes: usize,
}

impl Default for WorkflowConfig {
    fn default() -> Self {
        Self {
            key: "uigram.workflow".into(),
            history_limit: 32,
            max_bytes: 64 * 1024,
        }
    }
}

#[derive(Clone)]
struct EventBinding {
    scope: Scope,
    id: EventId,
    fence: EventFence,
}

#[derive(Clone)]
pub struct Driver {
    engine: Engine,
    config: Arc<WorkflowConfig>,
    clock: Clock,
    event_binding: Option<EventBinding>,
}

impl Driver {
    pub fn new(engine: Engine, config: WorkflowConfig) -> Result<Self, WorkflowError> {
        if config.key.is_empty() || config.key.len() > 120 {
            return Err(WorkflowError::Definition(
                "workflow data key must contain 1–120 bytes".into(),
            ));
        }
        if config.history_limit == 0 || config.max_bytes == 0 {
            return Err(WorkflowError::Definition(
                "workflow history_limit and max_bytes must be nonzero".into(),
            ));
        }
        Ok(Self {
            engine,
            config: Arc::new(config),
            clock: Clock::new(),
            event_binding: None,
        })
    }

    /// Bind this handler invocation to its durable inbox claim. Pass the
    /// claimed envelope: its scope, ID, actor and typed event must match.
    /// The engine rechecks the lease before committing.
    pub fn for_event(&self, context: &Context) -> Self {
        Self {
            engine: self.engine.clone(),
            config: self.config.clone(),
            clock: self.clock.clone(),
            event_binding: Some(EventBinding {
                scope: context.envelope.scope.clone(),
                id: context.envelope.id.clone(),
                fence: context.fence,
            }),
        }
    }

    pub async fn inspect<W: Workflow>(
        &self,
        scope: &Scope,
        workflow: &W,
    ) -> Result<Option<Snapshot<W::Data>>, WorkflowError> {
        let budget = read_budget()?;
        budget
            .acknowledge(self.engine.repository().read_state_projected(scope, |row| {
                // Check the storage reply before decoding. Application hooks
                // are outside the storage budget and the backend lock.
                budget.check()?;
                let Some((_, state)) = row else {
                    return Ok(None);
                };
                let Some(stored) = self.stored(&state)? else {
                    return Ok(None);
                };
                if stored.workflow != workflow.id() {
                    return Ok(None);
                }
                let history_depth = stored.history.len();
                self.validate_history_bound(history_depth)?;
                let unchecked = || Ok::<_, WorkflowError>(());
                validate_history(workflow, stored.history, unchecked)?;
                Ok(Some(Snapshot {
                    data: decode(workflow, stored.data, stored.status, unchecked)?,
                    status: stored.status,
                    expires_at_ms: stored.expires_at_ms,
                    history_depth,
                    feedback: stored.feedback,
                }))
            }))
            .await?
    }

    /// Prepare an explicit application projection for `lifecycle::handoff::Journal`.
    /// The transform reviews both current data and back-navigation checkpoints for
    /// references that belong to the old chat. A fresh instance fences old timeout
    /// events; the original absolute deadline is preserved. No message is copied.
    /// Persist/reuse the returned plan, or recover it from the frozen source after
    /// an interrupted run. Regenerating a plan creates a different timeout token.
    /// The journal rechecks both state revisions before accepting the plan.
    /// A timer needs a destination inbox read only if the observed controls
    /// show a stored job or queued job occurrence. Blocked destinations,
    /// exhausted job capacity, and timer collisions fail before the transform.
    /// Cancellation is checked between projections; it cannot interrupt a
    /// running transform.
    pub async fn prepare_handoff<W: Workflow>(
        &self,
        workflow: &W,
        source: &Scope,
        options: HandoffOptions,
        mut transform: impl FnMut(W::Data) -> Result<W::Data, WorkflowError>,
        cancel: &CancellationToken,
    ) -> Result<handoff::Plan, WorkflowError> {
        self.validate_definition(workflow)?;
        check_cancel(cancel)?;
        handoff::validate_route(options.id, options.protocol, source, &options.destination)?;
        let scopes = [source.clone(), options.destination];
        let repository = self.engine.repository();
        let backend = repository.backend();
        let budget = read_budget()?;
        let cancelled = || WorkflowError::from(EngineError::Cancelled);
        let [record, destination]: [_; 2] = match budget
            .read_cancellable(backend.load_states(&scopes), cancel, cancelled)
            .await
        {
            Ok(states) => states.try_into().map_err(|_| {
                StoreError::Corrupt("store returned a mismatched state batch".into())
            })?,
            Err(WorkflowError::Store(StoreError::BatchCapacity)) => {
                // An individually legal pair may not fit in a single reply.
                // The journal checks each logical revision independently.
                let [source, destination] = &scopes;
                let (source, destination) = budget
                    .read_cancellable(
                        async {
                            tokio::try_join!(
                                backend.load_state(source),
                                backend.load_state(destination)
                            )
                        },
                        cancel,
                        cancelled,
                    )
                    .await?;
                [source, destination]
            }
            Err(error) => return Err(error),
        };
        let mut record = record
            .ok_or_else(|| StoreError::Invalid("workflow handoff source is absent".into()))?;
        record.control.require_available()?;
        record.control.require_handoff_safe()?;
        let destination_control = if let Some(destination) = destination {
            if destination.state.workflows.contains_key(&self.config.key) {
                return Err(WorkflowError::Active);
            }
            let revision = Some(destination.control.state_revision);
            if !destination.control.matches_handoff_destination(revision) {
                return Err(StoreError::Conflict.into());
            }
            Some(destination.control)
        } else {
            None
        };
        let mut stored = self
            .take_stored(&mut record.state)?
            .filter(|s| s.workflow == workflow.id())
            .ok_or(WorkflowError::Inactive)?;
        self.validate_history_bound(stored.history.len())?;
        let source_revision = record.control.state_revision;
        drop(record);
        if stored.active_deadline().is_some()
            && let Some(control) = destination_control
        {
            handoff::check_job_room(control.inbox, 1)?;
        }
        stored.instance = Uuid::new_v4();
        let timeout = stored.timeout(&self.config.key);
        let destination_revision = destination_control.map(|control| control.state_revision);
        if let (Some(timer), Some(control)) = (&timeout, destination_control)
            && (control.inbox.job_count != 0 || control.inbox.queued_job_count != 0)
        {
            let inbox = budget
                .read_cancellable(
                    repository.load_inbox_proposal(&scopes[1]),
                    cancel,
                    cancelled,
                )
                .await?
                .ok_or(StoreError::Conflict)?;
            let current = inbox.control();
            if !current.matches_handoff_destination(destination_revision) {
                return Err(StoreError::Conflict.into());
            }
            handoff::check_job_room(current.inbox, 1)?;
            handoff::check_single_job(current.inbox, inbox.view(), timer)?;
        }
        // Count the metadata and exact outer framing once using empty blobs.
        // Each projection then consumes its payload and any extra framing.
        let data = std::mem::take(&mut stored.data);
        let mut history = std::mem::take(&mut stored.history);
        let depth = history.len();
        let limit = self.proposal_size_limit(&stored)?;
        let empty_blob = binary::serialized_size(&stored.data, limit).map_err(|_| size_error())?;
        let wrapper = stored
            .borrow_body()
            .map_body(|data, _| (data, EmptyCheckpoints(depth)));
        let frame = binary::serialized_size(&wrapper, limit).map_err(|_| size_error())?;
        let mut remaining = limit - frame;
        let check = || check_cancel(cancel);
        let mut project =
            |value: Bytes, status, checkpoints_left| -> Result<Bytes, WorkflowError> {
                // Every remaining checkpoint needs at least one byte of payload.
                let room = remaining
                    .checked_sub(checkpoints_left)
                    .filter(|room| *room != 0)
                    .ok_or_else(size_error)?;
                let data = decode(workflow, &value, status, check)?;
                drop(value);
                let data = transform(data)?;
                let projected = encode_data(workflow, data, status, room, check)?;
                let framed = binary::serialized_size(&projected, room + empty_blob)
                    .map_err(|_| size_error())?;
                remaining -= framed - empty_blob;
                decode(workflow, &projected, status, check)?;
                Ok(projected)
            };
        stored.data = project(data, stored.status, depth)?;
        for (left, checkpoint) in (0..depth).rev().zip(&mut history) {
            *checkpoint = project(std::mem::take(checkpoint), Status::Active, left)?;
        }
        stored.history = history;
        check_cancel(cancel)?;
        let jobs = timeout.into_iter().collect();
        let [source, destination_scope] = scopes;
        let plan = handoff::Plan {
            id: options.id,
            protocol: options.protocol,
            source,
            destination: destination_scope,
            source_revision,
            destination_revision,
            data_changes: BTreeMap::new(),
            workflow: Some((self.config.key.clone(), stored)),
            jobs,
        };
        plan.validate()?;
        check_cancel(cancel)?;
        Ok(plan)
    }

    /// The input envelope supplies the deduplication identity and owner. Resume
    /// preserves an active instance and its deadline, rendering it timed out if
    /// due before or while preparing its screen. RejectActive blocks only an
    /// unexpired active instance.
    /// Replace ignores the old workflow value, but still checks the event and revision.
    /// If the deadline passes after the proposal reaches the engine but before its
    /// intent write, [`EngineError::ProposalExpired`] leaves the instance unchanged.
    pub async fn start<W: Workflow>(
        &self,
        workflow: &W,
        event: &Envelope,
        options: StartOptions,
        cancel: &CancellationToken,
    ) -> Result<State, WorkflowError> {
        self.validate_definition(workflow)?;
        self.authorize_input(event, false)?;
        if matches!(event.event, Event::Callback { .. }) && options.expected_generation.is_none() {
            return Err(WorkflowError::GenerationRequired);
        }
        let snapshot = self.load_input(event, cancel).await?;
        self.input_event(&snapshot, event)?;
        let state = snapshot.state();
        if state.applied_events.contains(&event.id) {
            return self.recover_event(snapshot, event, cancel).await;
        }
        if let Some(expected) = options.expected_generation
            && state.generation != expected
        {
            return Err(EngineError::Stale {
                expected,
                actual: state.generation,
            }
            .into());
        }
        // Replace leaves `existing` empty, so it takes the fresh-start path.
        let existing = if options.policy == StartPolicy::Replace {
            None
        } else {
            self.stored(state)?
        };
        check_cancel(cancel)?;
        let now = self.clock.now();
        let (mut stored, data) = match (options.policy, existing) {
            (StartPolicy::Resume, Some(current))
                if current.status == Status::Active && current.workflow == workflow.id() =>
            {
                self.validate_history_bound(current.history.len())?;
                validate_history(workflow, current.history, || check_cancel(cancel))?;
                let data = decode(workflow, current.data, current.status, || {
                    check_cancel(cancel)
                })?;
                (current.into_proposal(None, false), data)
            }
            (_, Some(current)) if current.status == Status::Active && !current.expired_at(now) => {
                return Err(WorkflowError::Active);
            }
            (_, current) => {
                if let Some(current) = current.filter(|s| s.workflow == workflow.id()) {
                    self.validate_history_bound(current.history.len())?;
                    validate_history(workflow, current.history, || check_cancel(cancel))?;
                    decode(workflow, current.data, current.status, || {
                        check_cancel(cancel)
                    })?;
                }
                self.initial(workflow, options.timeout, cancel)?
            }
        };
        let generation = state.generation;
        let deadline = stored.active_deadline();
        let screen = self.prepare_screen(
            &stored,
            generation,
            deadline,
            cancel,
            |status, feedback, next| Ok(workflow.screen(&data, status, feedback, next)?),
        )?;
        let (stored, screen, deadline) = if let Some(screen) = screen {
            let mut owned = stored.into_owned();
            check_cancel(cancel)?;
            if self.expired(deadline) {
                drop(screen);
                let screen =
                    self.prepare_timeout_screen(workflow, &mut owned, &data, generation, cancel)?;
                (owned, screen, None)
            } else {
                (owned, screen, deadline)
            }
        } else {
            let screen =
                self.prepare_timeout_screen(workflow, &mut stored, &data, generation, cancel)?;
            (stored.into_owned(), screen, None)
        };
        drop(data);
        let transition = self.prepare_transition(event, stored, screen, false);
        self.commit(snapshot, transition, deadline, cancel).await
    }

    /// Invalid input is rendered as bounded feedback and durably acknowledged.
    /// Callback callers must authenticate payload ownership/expiry before passing
    /// the token's generation. A bound internal timeout must come from this
    /// workflow instance's scheduled inbox occurrence.
    /// If the engine reports [`EngineError::ProposalExpired`], retry the same
    /// input against the retained state; the late decision was not applied.
    pub async fn handle<W: Workflow>(
        &self,
        workflow: &W,
        event: &Envelope,
        command: Command,
        expected_generation: Option<u64>,
        cancel: &CancellationToken,
    ) -> Result<State, WorkflowError> {
        self.validate_definition(workflow)?;
        let timeout_payload = match (&event.event, command) {
            (Event::Internal { name, payload }, Command::Timeout) if name == TIMEOUT_EVENT => {
                Some(payload)
            }
            _ => None,
        };
        self.authorize_input(event, timeout_payload.is_some())?;
        if matches!(event.event, Event::Callback { .. }) && expected_generation.is_none() {
            return Err(WorkflowError::GenerationRequired);
        }
        let snapshot = self.load_input(event, cancel).await?;
        let input_event = self.input_event(&snapshot, event)?;
        let timeout_job = if timeout_payload.is_some()
            && let Some(fence) = self.event_fence()
        {
            // Check scheduler provenance before inspecting the workflow or
            // replaying a receipt. An ordinary FIFO head may copy the payload.
            let Some(job) = snapshot
                .claimed_job(fence)
                .filter(|job| self.is_timeout_job(&job.id))
            else {
                return Ok(snapshot.into_state());
            };
            Some(job)
        } else {
            None
        };
        let state = snapshot.state();
        if state.applied_events.contains(&event.id) {
            return self.recover_event(snapshot, event, cancel).await;
        }
        if let Some(expected) = expected_generation
            && state.generation != expected
        {
            return Err(EngineError::Stale {
                expected,
                actual: state.generation,
            }
            .into());
        }
        let stored = self
            .stored(state)?
            .filter(|s| s.workflow == workflow.id() && s.status == Status::Active);
        let Some(mut stored) = stored else {
            if command == Command::Timeout {
                return Ok(snapshot.into_state());
            }
            return Err(WorkflowError::Inactive);
        };
        if let Some(payload) = timeout_payload
            && (payload.get("workflow").and_then(Value::as_str) != Some(workflow.id())
                || payload
                    .get("instance")
                    .and_then(Value::as_str)
                    .and_then(|id| Uuid::parse_str(id).ok())
                    != Some(stored.instance)
                || timeout_job.is_some_and(|job| job.token != stored.instance))
        {
            return Ok(snapshot.into_state());
        }
        let finishing_own_job = timeout_job.is_some();
        check_cancel(cancel)?;
        let generation = state.generation;
        let deadline = stored.expires_at_ms;
        let expired = || self.expired(deadline);
        enum ActiveCommand {
            Back,
            Cancel,
            Input,
        }
        let active = match command {
            Command::Back => Some(ActiveCommand::Back),
            Command::Cancel => Some(ActiveCommand::Cancel),
            Command::Input => Some(ActiveCommand::Input),
            Command::Timeout => {
                let now = self.clock.now();
                match (deadline, timeout_payload) {
                    (Some(at), _) if at <= now => None,
                    (Some(at), Some(_)) => {
                        // Keep a valid early scheduler occurrence pending without
                        // running any application hooks.
                        return Err(WorkflowError::TimerNotDue(Deadline::from_millis(
                            u128::from(at),
                        )));
                    }
                    _ => return Ok(snapshot.into_state()),
                }
            }
        };
        self.validate_history_bound(stored.history.len())?;
        let check = || check_cancel(cancel);
        let data = decode(workflow, stored.data, stored.status, check)?;
        // Back validates all the retained state before promoting its latest
        // checkpoint. A due workflow retains the original history instead.
        let (previous, historical) = if matches!(active, Some(ActiveCommand::Back)) && !expired() {
            stored
                .history
                .split_last()
                .map_or((None, stored.history), |(last, earlier)| {
                    (Some(last), earlier)
                })
        } else {
            (None, stored.history)
        };
        validate_history(workflow, historical, check)?;
        let previous = previous
            .map(|value| {
                let data = decode(workflow, value, Status::Active, check)?;
                Ok::<_, WorkflowError>((!expired()).then_some((value, data)))
            })
            .transpose()?
            .flatten();
        check_cancel(cancel)?;
        let (mut stored, data) = if let Some(command) = active.filter(|_| !expired()) {
            // Both outcomes clear feedback, so only clone metadata still used.
            stored.feedback = None;
            let mut candidate = stored.clone();
            let mut retained_data = Some(data);
            let check_candidate = || {
                check()?;
                if expired() {
                    return Err(ProposalFailure::Expired);
                }
                Ok(())
            };
            let proposal = (|| -> Result<(Proposal<'_>, Screen), ProposalFailure> {
                let mut prepared_data = None;
                let mut next_data = None;
                let mut checkpoint = false;
                match command {
                    ActiveCommand::Cancel => {
                        workflow.validate_state(
                            retained_data
                                .as_ref()
                                .expect("cancel keeps the retained data"),
                            Status::Cancelled,
                        )?;
                        candidate.status = Status::Cancelled;
                    }
                    ActiveCommand::Back => {
                        if let Some((value, previous)) = previous {
                            candidate.data = value;
                            candidate.history = historical;
                            prepared_data = Some(previous);
                        } else {
                            candidate.feedback = Some("No earlier step is available.".into());
                        }
                    }
                    ActiveCommand::Input => {
                        let parsed = workflow.parse(input_event);
                        check_candidate()?;
                        let decision = match parsed {
                            Ok(input) => {
                                let mut data = retained_data
                                    .take()
                                    .expect("input starts from retained data");
                                let advanced = workflow.advance(&mut data, input);
                                check_candidate()?;
                                match advanced {
                                    Ok(decision) => Ok((decision, data)),
                                    Err(feedback) => {
                                        drop(data);
                                        retained_data = Some(decode(
                                            workflow,
                                            stored.data,
                                            stored.status,
                                            check,
                                        )?);
                                        check_candidate()?;
                                        Err(feedback)
                                    }
                                }
                            }
                            Err(feedback) => Err(feedback),
                        };
                        match decision {
                            Ok((decision, data)) => {
                                if decision == Decision::Complete {
                                    candidate.status = Status::Complete;
                                }
                                next_data = Some(encode_data(
                                    workflow,
                                    data,
                                    candidate.status,
                                    self.config.max_bytes,
                                    check_candidate,
                                )?);
                                checkpoint = decision == Decision::Advance;
                                if checkpoint
                                    && candidate.history.len() == self.config.history_limit
                                {
                                    candidate.history = &candidate.history[1..];
                                }
                            }
                            Err(mut feedback) => {
                                if feedback.len() > FEEDBACK_CHAR_LIMIT
                                    && let Some((end, _)) =
                                        feedback.char_indices().nth(FEEDBACK_CHAR_LIMIT)
                                {
                                    feedback.truncate(end);
                                }
                                if feedback.capacity() > FEEDBACK_CHAR_LIMIT * char::MAX_LEN_UTF8 {
                                    // Truncating a String keeps its allocation. Do not
                                    // retain a large application buffer in the store.
                                    feedback = feedback.as_str().to_owned();
                                }
                                candidate.feedback = Some(feedback);
                            }
                        }
                    }
                }
                let candidate = candidate.into_proposal(next_data, checkpoint);
                let screen = self
                    .prepare_screen(
                        &candidate,
                        generation,
                        deadline,
                        cancel,
                        |status, feedback, next| {
                            let normalized;
                            let data = if let Cow::Owned(value) = &candidate.data {
                                normalized = decode(workflow, value, status, check_candidate)?;
                                &normalized
                            } else {
                                prepared_data
                                    .as_ref()
                                    .or(retained_data.as_ref())
                                    .expect("proposal has prepared or retained data")
                            };
                            Ok(workflow.screen(data, status, feedback, next)?)
                        },
                    )?
                    .ok_or(ProposalFailure::Expired)?;
                Ok((candidate, screen))
            })();
            let candidate = match proposal {
                Ok(candidate) => Some(candidate),
                Err(ProposalFailure::Expired) => None,
                Err(ProposalFailure::Failed(error)) => return Err(error),
            };
            check()?;
            if let Some((candidate, screen)) = candidate.filter(|_| !expired()) {
                let candidate = candidate.into_owned();
                check()?;
                if !expired() {
                    drop(retained_data);
                    let transition =
                        self.prepare_transition(event, candidate, screen, finishing_own_job);
                    return self.commit(snapshot, transition, deadline, cancel).await;
                }
            }
            // Back, cancellation, and rejected parsing did not mutate the
            // retained typed data. Reload it only if input took ownership.
            let data = match retained_data {
                Some(data) => data,
                None => decode(workflow, stored.data, stored.status, check)?,
            };
            (stored.into_proposal(None, false), data)
        } else {
            (stored.into_proposal(None, false), data)
        };
        let screen =
            self.prepare_timeout_screen(workflow, &mut stored, &data, generation, cancel)?;
        drop(data);
        let transition =
            self.prepare_transition(event, stored.into_owned(), screen, finishing_own_job);
        self.commit(snapshot, transition, None, cancel).await
    }

    fn authorize_input(&self, event: &Envelope, timeout: bool) -> Result<(), WorkflowError> {
        if self
            .event_binding
            .as_ref()
            .is_some_and(|binding| binding.scope != event.scope || binding.id != event.id)
        {
            return Err(WorkflowError::EventMismatch);
        }
        if timeout && matches!(event.event, Event::Internal { .. }) && event.actor.is_none() {
            return Ok(());
        }
        if event.scope.owner.is_some() && event.scope.owner != event.actor {
            return Err(WorkflowError::Owner);
        }
        Ok(())
    }

    fn event_fence(&self) -> Option<EventFence> {
        self.event_binding.as_ref().map(|binding| binding.fence)
    }

    fn is_timeout_job(&self, id: &JobId) -> bool {
        id.0.strip_prefix(TIMEOUT_JOB_PREFIX) == Some(self.config.key.as_str())
    }

    async fn load_input(
        &self,
        event: &Envelope,
        cancel: &CancellationToken,
    ) -> Result<ScopeSnapshot, WorkflowError> {
        let snapshot =
            read_with_cancel(cancel, self.engine.repository().load_snapshot(&event.scope)).await?;
        snapshot.view().handoff.require_available(&event.scope)?;
        Ok(snapshot)
    }

    fn input_event<'a>(
        &self,
        snapshot: &'a ScopeSnapshot,
        event: &'a Envelope,
    ) -> Result<&'a Event, WorkflowError> {
        let record = snapshot.view();
        let Some(fence) = self.event_fence() else {
            return Ok(&event.event);
        };
        let entry = record.inbox.require_fence(fence, self.clock.now())?;
        // Check decision inputs, not advisory metadata or retained wire bytes.
        if entry.envelope.scope != event.scope
            || entry.envelope.id != event.id
            || entry.envelope.actor != event.actor
            || !same_input_event(&entry.envelope.event, &event.event)
        {
            return Err(WorkflowError::EventMismatch);
        }
        // Cancellation or replacement can leave a leased queue head in place
        // until its worker settles. It cannot replay or run workflow hooks.
        if !crate::scheduler::entry_active(record.inbox.jobs, entry) {
            return Err(StoreError::JobCancelled.into());
        }
        // Use the durable input even when a typed event's PartialEq treats
        // distinct representations (for example, signed float zero) as equal.
        Ok(&entry.envelope.event)
    }

    async fn recover_event(
        &self,
        snapshot: ScopeSnapshot,
        event: &Envelope,
        cancel: &CancellationToken,
    ) -> Result<State, WorkflowError> {
        let transition = Transition {
            event_id: Some(event.id.clone()),
            event_fence: self.event_fence(),
            ..Default::default()
        };
        Ok(self
            .engine
            .transition_from(snapshot, transition, None, cancel)
            .await?)
    }

    fn validate_definition<W: Workflow>(&self, workflow: &W) -> Result<(), WorkflowError> {
        if workflow.id().is_empty() || workflow.id().len() > 128 {
            return Err(WorkflowError::Definition(
                "workflow requires a stable ID of at most 128 bytes".into(),
            ));
        }
        Ok(())
    }

    fn stored<'a>(&self, state: &'a State) -> Result<Option<StoredRef<'a>>, WorkflowError> {
        let Some(stored) = state.workflows.get(&self.config.key) else {
            return Ok(None);
        };
        self.check_stored(stored)?;
        Ok(Some(stored.borrow_body()))
    }

    fn take_stored(&self, state: &mut State) -> Result<Option<Stored>, WorkflowError> {
        state
            .workflows
            .remove(&self.config.key)
            .map(|stored| {
                self.check_stored(&stored)?;
                Ok(stored)
            })
            .transpose()
    }

    fn check_stored(&self, stored: &Stored) -> Result<(), WorkflowError> {
        binary::serialized_size(stored, self.config.max_bytes).map_err(|_| size_error())?;
        if !stored.valid_metadata() {
            return Err(WorkflowError::Data(
                "invalid stored workflow metadata".into(),
            ));
        }
        Ok(())
    }

    fn validate_history_bound(&self, depth: usize) -> Result<(), WorkflowError> {
        let limit = self.config.history_limit;
        if depth > limit {
            return Err(WorkflowError::Data(format!(
                "workflow history contains {depth} checkpoints; configured limit is {limit}"
            )));
        }
        Ok(())
    }

    fn proposal_size_limit(
        &self,
        stored: &Stored<impl Serialize, impl Serialize>,
    ) -> Result<usize, WorkflowError> {
        let limit = self.config.max_bytes;
        let growth = if stored.active_deadline().is_some() {
            // Timeout keeps the data, history and deadline. Make room for
            // changing the status and clearing feedback without rescanning
            // the workflow body.
            let measure =
                |fields| binary::serialized_size(&fields, limit).map_err(|_| size_error());
            let timed_out = measure((Status::TimedOut, None::<&str>))?;
            let current = measure((stored.status, stored.feedback.as_deref()))?;
            timed_out.saturating_sub(current)
        } else {
            0
        };
        Ok(limit - growth)
    }

    fn initial<W: Workflow>(
        &self,
        workflow: &W,
        timeout: Option<Duration>,
        cancel: &CancellationToken,
    ) -> Result<(Proposal<'static>, W::Data), WorkflowError> {
        let expires_at_ms = timeout
            .map(|duration| {
                if duration < Duration::from_millis(1) {
                    return Err(WorkflowError::Definition("invalid workflow timeout".into()));
                }
                u64::try_from(self.clock.deadline_after_wide(duration))
                    .map_err(|_| WorkflowError::Definition("timeout too large".into()))
            })
            .transpose()?;
        check_cancel(cancel)?;
        let data = workflow.initial()?;
        let value = encode_data(
            workflow,
            data,
            Status::Active,
            self.config.max_bytes,
            || check_cancel(cancel),
        )?;
        // Render exactly what a later resume reads; serialization succeeding
        // does not guarantee the value can be decoded into the workflow type.
        let data = decode(workflow, &value, Status::Active, || check_cancel(cancel))?;
        let stored = Stored {
            workflow: workflow.id().into(),
            data: Cow::Owned(value),
            history: ProposalHistory::default(),
            status: Status::Active,
            expires_at_ms,
            feedback: None,
            instance: Uuid::new_v4(),
        };
        Ok((stored, data))
    }

    fn expired(&self, deadline: Option<u64>) -> bool {
        deadline.is_some_and(|at| at <= self.clock.now())
    }

    fn prepare_screen(
        &self,
        stored: &Stored<impl Serialize, impl Serialize>,
        generation: u64,
        deadline: Option<u64>,
        cancel: &CancellationToken,
        render: impl FnOnce(Status, Option<&str>, u64) -> Result<Screen, ProposalFailure>,
    ) -> Result<Option<Screen>, WorkflowError> {
        check_cancel(cancel)?;
        if self.expired(deadline) {
            return Ok(None);
        }
        let next_generation = generation
            .checked_add(1)
            .ok_or_else(|| WorkflowError::Data("generation exhausted".into()))?;
        binary::serialized_size(stored, self.proposal_size_limit(stored)?)
            .map_err(|_| size_error())?;
        check_cancel(cancel)?;
        if self.expired(deadline) {
            return Ok(None);
        }
        let screen = match render(stored.status, stored.feedback.as_deref(), next_generation) {
            Ok(screen) => screen,
            Err(ProposalFailure::Expired) => return Ok(None),
            Err(ProposalFailure::Failed(error)) => return Err(error),
        };
        check_cancel(cancel)?;
        Ok((!self.expired(deadline)).then_some(screen))
    }

    fn prepare_timeout_screen<W: Workflow>(
        &self,
        workflow: &W,
        stored: &mut Stored<impl Serialize, impl Serialize>,
        data: &W::Data,
        generation: u64,
        cancel: &CancellationToken,
    ) -> Result<Screen, WorkflowError> {
        check_cancel(cancel)?;
        stored.time_out(workflow, data)?;
        Ok(self
            .prepare_screen(
                stored,
                generation,
                None,
                cancel,
                |status, feedback, next| Ok(workflow.screen(data, status, feedback, next)?),
            )?
            .expect("a timeout proposal has no cutoff"))
    }

    fn prepare_transition(
        &self,
        event: &Envelope,
        stored: Stored,
        screen: Screen,
        finishing_own_job: bool,
    ) -> Transition {
        let schedule = stored.timeout(&self.config.key);
        let mut transition = Transition::managed(screen);
        transition.workflow = Some((self.config.key.clone(), stored));
        if let Some(schedule) = schedule {
            transition.jobs.push(Mutation::Schedule(schedule));
        } else {
            // The runtime will finish its own occurrence. Cancelling it here
            // would invalidate the claim before a pending render could retry.
            if !finishing_own_job {
                transition.jobs.push(Mutation::Cancel(JobId(format!(
                    "{TIMEOUT_JOB_PREFIX}{}",
                    self.config.key
                ))));
            }
        }
        transition.event_id = Some(event.id.clone());
        transition.event_fence = self.event_fence();
        transition
    }

    async fn commit(
        &self,
        snapshot: ScopeSnapshot,
        transition: Transition,
        deadline: Option<u64>,
        cancel: &CancellationToken,
    ) -> Result<State, WorkflowError> {
        let generation = snapshot.state().generation;
        let cutoff = deadline.and_then(|epoch_ms| self.clock.instant_at_ms(epoch_ms));
        Ok(self
            .engine
            .transition_from_before(snapshot, transition, Some(generation), cutoff, cancel)
            .await?)
    }
}

fn same_input_event(claimed: &Event, supplied: &Event) -> bool {
    match (claimed, supplied) {
        (
            Event::Internal {
                name: claimed_name,
                payload: claimed_payload,
            },
            Event::Internal {
                name: supplied_name,
                payload: supplied_payload,
            },
        ) => {
            claimed_name == supplied_name
                && crate::codec::json_values_equal(claimed_payload, supplied_payload)
        }
        _ => claimed == supplied,
    }
}

fn decode<W: Workflow, E: From<WorkflowError>>(
    workflow: &W,
    body: &[u8],
    status: Status,
    check: impl Fn() -> Result<(), E>,
) -> Result<W::Data, E> {
    check()?;
    let data = binary::decode(body).map_err(|e| WorkflowError::Data(e.to_string()))?;
    check()?;
    workflow.validate_state(&data, status)?;
    check()?;
    Ok(data)
}

fn validate_history<W: Workflow>(
    workflow: &W,
    history: &[Bytes],
    check: impl Fn() -> Result<(), WorkflowError>,
) -> Result<(), WorkflowError> {
    for checkpoint in history {
        decode(workflow, checkpoint, Status::Active, &check)?;
    }
    check()
}

fn read_budget() -> Result<StorageBudget, StoreError> {
    StorageBudget::new(Duration::from_secs(5), "workflow storage read timed out")
}

fn check_cancel(cancel: &CancellationToken) -> Result<(), WorkflowError> {
    if cancel.is_cancelled() {
        Err(EngineError::Cancelled.into())
    } else {
        Ok(())
    }
}

async fn read_with_cancel<T>(
    cancel: &CancellationToken,
    work: impl Future<Output = Result<T, StoreError>>,
) -> Result<T, WorkflowError> {
    read_budget()?
        .read_cancellable(work, cancel, || EngineError::Cancelled.into())
        .await
}

fn size_error() -> WorkflowError {
    WorkflowError::Data("workflow exceeds configured size bound".into())
}

fn encode_data<W: Workflow, E: From<WorkflowError>>(
    workflow: &W,
    data: W::Data,
    status: Status,
    limit: usize,
    check: impl Fn() -> Result<(), E>,
) -> Result<Bytes, E> {
    check()?;
    workflow.validate_state(&data, status)?;
    check()?;
    let mut body = Vec::new();
    binary::append(&data, &mut body, limit).map_err(|error| match error {
        binary::Error::Capacity => size_error(),
        _ => WorkflowError::Data(error.to_string()),
    })?;
    drop(data);
    check()?;
    Ok(Bytes::from(body))
}

/// Register active definitions here and route TIMEOUT_EVENT internal events to it.
/// Other event types still use the application's ordinary routes and middleware.
pub struct TimeoutRouter {
    driver: Driver,
    definitions: BTreeMap<String, Arc<dyn Handler>>,
}

impl TimeoutRouter {
    pub fn new(driver: Driver) -> Self {
        Self {
            driver,
            definitions: BTreeMap::new(),
        }
    }
    pub fn register<W: Workflow + 'static>(
        &mut self,
        workflow: Arc<W>,
    ) -> Result<(), WorkflowError> {
        self.driver.validate_definition(workflow.as_ref())?;
        if self.definitions.contains_key(workflow.id()) {
            return Err(WorkflowError::Definition(
                "duplicate workflow definition".into(),
            ));
        }
        self.definitions.insert(
            workflow.id().into(),
            Arc::new(TimeoutHandler {
                driver: self.driver.clone(),
                workflow,
            }),
        );
        Ok(())
    }
}

#[async_trait::async_trait]
impl Handler for TimeoutRouter {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        let Event::Internal { name, payload } = &context.envelope.event else {
            return Err(HandlerError::Rejected(
                "expected internal workflow timeout".into(),
            ));
        };
        if name != TIMEOUT_EVENT {
            return Err(HandlerError::Rejected(
                "unknown internal workflow event".into(),
            ));
        }
        // Only this driver's scheduled occurrence can be a timer. The stored
        // claim and instance token are still rechecked before effectful work.
        if !context
            .job_id
            .as_ref()
            .is_some_and(|id| self.driver.is_timeout_job(id))
        {
            return Ok(());
        }
        let id = payload
            .get("workflow")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty() && id.len() <= 128)
            .ok_or_else(|| {
                HandlerError::Rejected("workflow timeout has no valid definition ID".into())
            })?;
        let definition = self.definitions.get(id).ok_or_else(|| {
            HandlerError::Rejected(format!("timeout workflow {id:?} is not registered"))
        })?;
        definition.handle(context).await
    }
}

struct TimeoutHandler<W> {
    driver: Driver,
    workflow: Arc<W>,
}
#[async_trait::async_trait]
impl<W: Workflow + 'static> Handler for TimeoutHandler<W> {
    async fn handle(&self, context: &Context) -> Result<(), HandlerError> {
        self.driver
            .for_event(context)
            .handle(
                self.workflow.as_ref(),
                &context.envelope,
                Command::Timeout,
                None,
                &context.cancel,
            )
            .await
            .map(|_| ())
            .map_err(|error| {
                let schedule = match &error {
                    WorkflowError::TimerNotDue(at) => Some(RetrySchedule::At(*at)),
                    WorkflowError::Store(
                        StoreError::Unavailable(_)
                        | StoreError::Conflict
                        | StoreError::Busy { .. }
                        | StoreError::LeaseLost,
                    )
                    | WorkflowError::Engine(
                        EngineError::Store(
                            StoreError::Unavailable(_)
                            | StoreError::Conflict
                            | StoreError::Busy { .. }
                            | StoreError::LeaseLost,
                        )
                        | EngineError::Stale { .. }
                        | EngineError::Rate(crate::rate::Error::Store(
                            StoreError::Unavailable(_) | StoreError::Conflict,
                        ))
                        | EngineError::Cancelled
                        | EngineError::Transport(
                            TransportError::Retryable(_) | TransportError::Uncertain(_),
                        ),
                    ) => Some(RetrySchedule::After(Duration::from_secs(1))),
                    WorkflowError::Engine(error) => error.retry_schedule(),
                    _ => None,
                };
                match schedule {
                    Some(schedule) => HandlerError::Retry {
                        message: error.to_string(),
                        schedule,
                    },
                    None => HandlerError::Rejected(error.to_string()),
                }
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        model::{BotId, UserId},
        simulation::SimulatedTransport,
        store::MemoryStore,
    };

    struct BinaryWorkflow;

    impl Workflow for BinaryWorkflow {
        type Data = BTreeMap<(u8, u8), Bytes>;
        type Input<'event> = u8;

        fn id(&self) -> &str {
            "binary-workflow"
        }

        fn initial(&self) -> Result<Self::Data, WorkflowError> {
            Ok(BTreeMap::from([((1, 2), Bytes::from(vec![1; 160]))]))
        }

        fn parse<'event>(&self, event: &'event Event) -> Result<Self::Input<'event>, String> {
            let Event::Internal { payload, .. } = event else {
                return Err("expected an internal input".into());
            };
            payload
                .as_u64()
                .and_then(|value| u8::try_from(value).ok())
                .ok_or_else(|| "expected a byte".into())
        }

        fn advance(&self, data: &mut Self::Data, input: u8) -> Result<Decision, String> {
            data.insert((1, 2), Bytes::from(vec![input; 160]));
            Ok(Decision::Advance)
        }

        fn screen(
            &self,
            data: &Self::Data,
            _status: Status,
            _feedback: Option<&str>,
            _generation: u64,
        ) -> Result<Screen, WorkflowError> {
            Ok(Screen::text(
                self.id(),
                format!("Step {}", data[&(1, 2)][0]),
            ))
        }
    }

    #[tokio::test]
    async fn binary_data_and_checkpoints_share_the_workflow_size_bound() {
        let driver = Driver::new(
            Engine::new(
                Arc::new(MemoryStore::default()),
                Arc::new(SimulatedTransport::default()),
            ),
            WorkflowConfig {
                max_bytes: 512,
                ..WorkflowConfig::default()
            },
        )
        .unwrap();
        let workflow = BinaryWorkflow;
        let scope = Scope::private(BotId(1), UserId(42));
        let event = |value: u8| Envelope {
            id: EventId(format!("binary-step-{value}")),
            scope: scope.clone(),
            actor: Some(UserId(42)),
            actor_language_code: None,
            received_at_ms: 0,
            event: Event::Internal {
                name: "binary-input".into(),
                payload: Value::from(value).into(),
            },
            raw: None,
            message_metadata: None,
        };
        let cancel = CancellationToken::new();

        driver
            .start(&workflow, &event(1), StartOptions::default(), &cancel)
            .await
            .unwrap();
        driver
            .handle(&workflow, &event(2), Command::Input, None, &cancel)
            .await
            .unwrap();
        assert!(matches!(
            driver
                .handle(&workflow, &event(3), Command::Input, None, &cancel)
                .await,
            Err(WorkflowError::Data(message)) if message == "workflow exceeds configured size bound"
        ));
        let current = driver.inspect(&scope, &workflow).await.unwrap().unwrap();
        assert_eq!(current.history_depth, 1);
        assert_eq!(current.data[&(1, 2)].as_ref(), &[2; 160]);

        driver
            .handle(&workflow, &event(4), Command::Back, None, &cancel)
            .await
            .unwrap();
        let current = driver.inspect(&scope, &workflow).await.unwrap().unwrap();
        assert_eq!(current.history_depth, 0);
        assert_eq!(current.data[&(1, 2)].as_ref(), &[1; 160]);
    }

    #[tokio::test]
    async fn handoff_preflights_destination_before_projecting_workflow_and_timer() {
        use crate::{
            inbox::Inbox,
            model::{Peer, Target},
            receipt::Protocol,
            scheduler::{DEFAULT_JOBS_PER_SCOPE, Job},
            store::{OperationId, Record, Store},
        };

        async fn check(store: Arc<dyn Store>) {
            let driver = Driver::new(
                Engine::new(store.clone(), Arc::new(SimulatedTransport::default())),
                WorkflowConfig::default(),
            )
            .unwrap();
            let inbox = Inbox::new(store.clone(), Default::default()).unwrap();
            let workflow = BinaryWorkflow;
            let cancel = CancellationToken::new();
            let scope = |peer| Scope {
                bot: BotId(1),
                target: Target::Chat {
                    peer,
                    thread: None,
                    business_connection: None,
                    direct_topic: None,
                    native_topic: None,
                },
                owner: None,
                viewport: "workflow-handoff".into(),
            };
            let encode = |byte| {
                encode_data(
                    &workflow,
                    BTreeMap::from([((1, 2), Bytes::from(vec![byte; 160]))]),
                    Status::Active,
                    4096,
                    || Ok::<_, WorkflowError>(()),
                )
                .unwrap()
            };
            for (id, timed, occupied_timer) in [(1, false, true), (2, true, true), (3, true, false)]
            {
                let source = scope(Peer::Group(id));
                let destination = scope(Peer::Channel(id + 2));
                let options = HandoffOptions {
                    id: OperationId(Uuid::new_v4()),
                    protocol: Protocol::BotApi,
                    destination: destination.clone(),
                };
                let deadline = driver.clock.now() + 60_000;
                let old_instance = Uuid::new_v4();
                let timer_id = JobId(format!("{TIMEOUT_JOB_PREFIX}{}", driver.config.key));
                let mut original = Record {
                    state_revision: 7,
                    ..Record::default()
                };
                let stored = Stored {
                    workflow: workflow.id().into(),
                    data: encode(2),
                    history: vec![encode(1)],
                    status: Status::Active,
                    expires_at_ms: timed.then_some(deadline),
                    feedback: None,
                    instance: old_instance,
                };
                if let Some(timer) = stored.timeout(&driver.config.key) {
                    original
                        .inbox
                        .jobs
                        .insert(timer.id.clone(), Job::scheduled(&timer));
                }
                original
                    .state
                    .workflows
                    .insert(driver.config.key.clone(), stored);
                assert!(
                    store
                        .compare_exchange(&source, None, &original, None)
                        .await
                        .unwrap()
                );
                let mut target = Record {
                    state_revision: 3,
                    ..Record::default()
                };
                target.state.needs_reconcile = true;
                target.state.data.insert("destination".into(), 9.into());
                let occupying =
                    Schedule::once(timer_id.clone(), "existing".into(), Value::Null, deadline);
                if occupied_timer {
                    target
                        .inbox
                        .jobs
                        .insert(timer_id.clone(), Job::scheduled(&occupying));
                }
                assert!(
                    store
                        .compare_exchange(&destination, None, &target, None)
                        .await
                        .unwrap()
                );
                inbox
                    .ingest(Envelope {
                        id: EventId("unrelated-input".into()),
                        scope: destination.clone(),
                        actor: None,
                        actor_language_code: None,
                        received_at_ms: 0,
                        event: Event::Internal {
                            name: "unrelated-input".into(),
                            payload: Value::Null.into(),
                        },
                        message_metadata: None,
                        raw: None,
                    })
                    .await
                    .unwrap();

                let no_projection = |_| panic!("transformed an inadmissible destination");
                assert!(matches!(
                    driver
                        .prepare_handoff(
                            &workflow,
                            &source,
                            options.clone(),
                            no_projection,
                            &cancel
                        )
                        .await,
                    Err(WorkflowError::Store(StoreError::Conflict))
                ));
                let mut ready = store.load_state(&destination).await.unwrap().unwrap();
                let prior = ready.control;
                ready.control.version += 1;
                ready.state.needs_reconcile = false;
                assert!(
                    store
                        .compare_exchange_state(&destination, prior, &ready, None, None)
                        .await
                        .unwrap()
                );

                if timed && occupied_timer {
                    assert!(matches!(
                        driver
                            .prepare_handoff(
                                &workflow,
                                &source,
                                options.clone(),
                                no_projection,
                                &cancel
                            )
                            .await,
                        Err(WorkflowError::Store(StoreError::Conflict))
                    ));
                    let mut occupied = store.load(&destination).await.unwrap().unwrap();
                    let prior = occupied.control();
                    occupied.inbox.jobs.remove(&timer_id).unwrap();
                    for i in 0..DEFAULT_JOBS_PER_SCOPE {
                        let job = Schedule::once(
                            JobId(format!("occupied-{i}")),
                            "occupied".into(),
                            Value::Null,
                            deadline,
                        );
                        occupied
                            .inbox
                            .jobs
                            .insert(job.id.clone(), Job::scheduled(&job));
                    }
                    assert!(
                        store
                            .compare_exchange_inbox(&destination, prior, &occupied.inbox, None)
                            .await
                            .unwrap()
                    );
                    assert!(matches!(
                        driver
                            .prepare_handoff(
                                &workflow,
                                &source,
                                options.clone(),
                                no_projection,
                                &cancel
                            )
                            .await,
                        Err(WorkflowError::Store(StoreError::Capacity))
                    ));
                    let prior = store.load_control(&destination).await.unwrap().unwrap();
                    occupied
                        .inbox
                        .jobs
                        .remove(&JobId("occupied-0".into()))
                        .unwrap();
                    assert!(
                        store
                            .compare_exchange_inbox(&destination, prior, &occupied.inbox, None)
                            .await
                            .unwrap()
                    );
                }
                let plan = driver
                    .prepare_handoff(
                        &workflow,
                        &source,
                        options.clone(),
                        |mut data| {
                            let first = data[&(1, 2)][0];
                            data.insert((1, 2), Bytes::from(vec![first + 10; 160]));
                            Ok(data)
                        },
                        &cancel,
                    )
                    .await
                    .unwrap();
                assert_eq!(plan.source_revision, 7);
                assert_eq!(plan.destination_revision, Some(3));
                let receipt = handoff::Journal::new(store.clone(), Default::default())
                    .unwrap()
                    .run(&plan, &cancel)
                    .await
                    .unwrap();
                assert_eq!(receipt.installed_revision, 4);
                let installed = store.load(&destination).await.unwrap().unwrap();
                assert_eq!(installed.inbox.queue[0].envelope.id.0, "unrelated-input");
                assert_eq!(installed.state.get::<i32>("destination").unwrap(), Some(9));
                let workflow_data = &installed.state.workflows[&driver.config.key];
                let result = driver
                    .inspect(&destination, &workflow)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(result.data[&(1, 2)].as_ref(), &[12; 160]);
                assert_eq!(result.expires_at_ms, timed.then_some(deadline));
                let checkpoint =
                    binary::decode::<BTreeMap<(u8, u8), Bytes>>(&workflow_data.history[0]).unwrap();
                assert_eq!(checkpoint[&(1, 2)].as_ref(), &[11; 160]);
                let timer = &installed.inbox.jobs[&timer_id].schedule;
                if timed {
                    assert_ne!(timer.token, old_instance);
                    assert_eq!(timer.token, workflow_data.instance);
                    assert_eq!(timer.due_at_ms, deadline);
                    assert_eq!(
                        installed.inbox.jobs.len(),
                        if occupied_timer {
                            DEFAULT_JOBS_PER_SCOPE
                        } else {
                            1
                        }
                    );
                } else {
                    assert_eq!(timer, &occupying);
                }
                assert!(matches!(
                    driver
                        .prepare_handoff(&workflow, &source, options, no_projection, &cancel)
                        .await,
                    Err(WorkflowError::Store(StoreError::ScopeHandoff))
                ));
            }
        }

        check(Arc::new(MemoryStore::default())).await;
        #[cfg(feature = "redb")]
        {
            let directory = tempfile::tempdir().unwrap();
            check(Arc::new(
                crate::store::RedbStore::open(directory.path().join("workflow")).unwrap(),
            ))
            .await;
        }
    }
}
