//! Durable reconciliation executor. An operation is journaled before network IO;
//! observed state changes only when an outcome is confirmed.

use std::{
    collections::{BTreeMap, btree_map::Entry},
    sync::Arc,
    time::Duration,
};

use thiserror::Error;
use tokio::time::Instant;
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use uuid::Uuid;

use crate::codec::json_values_equal;
use crate::event::EventId;
use crate::inbox::RetrySchedule;
use crate::rate::{Deadline, RateController};
use crate::streaming::{Checkpoint as StreamCheckpoint, FrameWrite};
use crate::time::{Clock, before_deadline};
use crate::{model::*, plan::*, store::*, transport::*};

mod deletion;
mod drain;
mod edit_wave;
mod inline;
mod widget;
pub(crate) use drain::validate_journal_operations;
use drain::{DrainAdmission, DrainMode};
pub(crate) use edit_wave::validate_edit_wave;
pub(crate) use inline::validate_initialization;

#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub lease_duration: Duration,
    /// Budget for each transport request or render storage operation.
    /// Lease renewal is also bounded by the last acknowledged lease expiry.
    pub request_timeout: Duration,
    pub max_attempts: u32,
    pub replacement: ReplacementPolicy,
    pub history_limit: usize,
    pub transition_receipts: usize,
    /// Permanent adoption receipts; full capacity rejects new imports.
    pub adoption_receipts: usize,
    pub job_limits: crate::scheduler::Limits,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Navigation {
    #[default]
    Stay,
    Push,
    Back,
}

/// Application data, navigation and outbound screen effects share one commit.
/// A repeated event ID resumes its existing outbox instead of reapplying data.
#[derive(Debug, Clone, Default)]
pub struct Transition {
    pub screen: Option<Screen>,
    /// None keeps the active policy. Explicit ownership changes require a screen
    /// and Stay navigation; beginning a turn preserves earlier Telegram replies.
    pub rendering: Option<crate::rendering::Request>,
    /// Some replaces a value; None deletes it. Values may contain typed workflow state.
    pub data: BTreeMap<String, Option<serde_json::Value>>,
    /// Update the durable campaign checkpoint in the same transaction as jobs.
    pub broadcast: Option<Box<crate::broadcast::Progress>>,
    /// Update a workflow checkpoint with its render, jobs and event receipt.
    pub workflow: Option<(String, crate::workflow::Stored)>,
    pub navigation: Navigation,
    /// Ordinary retained messages to detach without sending any request for them.
    pub release_retained: Vec<String>,
    /// A deduplication receipt. With a fence, this must be the claimed event ID.
    pub event_id: Option<EventId>,
    /// Explicit precondition obtained separately; prefer a snapshot for read/modify/write.
    pub expected_revision: Option<u64>,
    pub jobs: Vec<crate::scheduler::Mutation>,
    pub event_fence: Option<crate::inbox::EventFence>,
    /// Require a new message in the final plan and reject the intent if a
    /// matching stop was durably admitted first. Committed intent recovers normally.
    /// With an event fence, the draft ID and original generation must still match.
    pub draft_id: Option<std::num::NonZeroI64>,
}

impl Transition {
    pub fn with_data<T: serde::Serialize>(
        mut self,
        key: impl Into<String>,
        value: T,
    ) -> Result<Self, DataError> {
        let key = key.into();
        if !valid_data_key(&key) {
            return Err(DataError::InvalidKey);
        }
        let value = serde_json::to_value(value).map_err(|source| DataError::Encode {
            key: key.clone(),
            source,
        })?;
        self.data.insert(key, Some(value));
        Ok(self)
    }

    pub fn without_data(mut self, key: impl Into<String>) -> Result<Self, DataError> {
        let key = key.into();
        if !valid_data_key(&key) {
            return Err(DataError::InvalidKey);
        }
        self.data.insert(key, None);
        Ok(self)
    }

    pub fn begin_conversation(screen: Screen) -> Self {
        Self {
            screen: Some(screen),
            rendering: Some(crate::rendering::Request::BeginConversation),
            ..Default::default()
        }
    }

    pub fn conversation(turn: crate::rendering::Turn, screen: Screen) -> Self {
        Self {
            screen: Some(screen),
            rendering: Some(crate::rendering::Request::Conversation { turn }),
            ..Default::default()
        }
    }

    pub fn managed(screen: Screen) -> Self {
        Self {
            screen: Some(screen),
            rendering: Some(crate::rendering::Request::Managed),
            ..Default::default()
        }
    }

    /// Update the current screen using its persisted rendering policy.
    pub fn update_current(screen: Screen) -> Self {
        Self {
            screen: Some(screen),
            ..Default::default()
        }
    }

    /// Push a screen in the managed viewport, saving the current one in history.
    pub fn push(screen: Screen) -> Self {
        Self {
            screen: Some(screen),
            navigation: Navigation::Push,
            ..Default::default()
        }
    }

    /// Pop the previously managed screen. Fails when history is empty.
    pub fn back() -> Self {
        Self {
            navigation: Navigation::Back,
            ..Default::default()
        }
    }

    /// Detach selected retained messages in an explicit managed replacement.
    /// Released messages stay in Telegram and their buttons may remain active there.
    pub fn release_retained(mut self, keys: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.release_retained
            .extend(keys.into_iter().map(Into::into));
        self
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReplacementPolicy {
    /// Replan newer screens when previous requests are definitely unaccepted.
    /// Confirmed messages remain observed, so required cleanup is preserved.
    #[default]
    SupersedeReady,
    /// Settle issued work and finish the previous screen where it is still rebuildable.
    FinishPrevious,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            lease_duration: Duration::from_secs(60),
            request_timeout: Duration::from_secs(30),
            max_attempts: 4,
            replacement: ReplacementPolicy::SupersedeReady,
            history_limit: 32,
            transition_receipts: 4096,
            adoption_receipts: crate::adoption::MAX_RECEIPTS,
            job_limits: crate::scheduler::Limits::default(),
        }
    }
}

#[derive(Debug, Error)]
pub enum EngineError {
    #[error(transparent)]
    Adoption(#[from] crate::adoption::Error),
    #[error(transparent)]
    Rendering(#[from] crate::rendering::Error),
    #[error(transparent)]
    Store(StoreError),
    #[error(transparent)]
    Data(#[from] DataError),
    #[error(transparent)]
    Plan(#[from] PlanError),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Rate(crate::rate::Error),
    #[error("render cancelled; unfinished work remains journaled")]
    Cancelled,
    /// The proposal expired without installing new intent. An earlier
    /// journal may have settled; only a fresh proposal needs to be rebuilt.
    #[error("render proposal expired before commit")]
    ProposalExpired,
    /// A known deadline for supervised work. Pass it to the inbox rather
    /// than sleeping in the handler or rebuilding committed intent.
    #[error("render deferred until {0:?}")]
    Deferred(Deadline),
    #[error("stale screen generation (expected {expected}, actual {actual})")]
    Stale { expected: u64, actual: u64 },
    /// A prior send remains unresolved and cannot safely proceed as a retry,
    /// including when a replay-safe transport definitively rejects replay.
    #[error("operation {0:?} has an ambiguous outcome and requires reconciliation")]
    Ambiguous(OperationId),
    #[error("invalid engine configuration: {0}")]
    Configuration(String),
    #[error("invalid delivery resolution: {0}")]
    Resolution(String),
    #[error("invalid application transition: {0}")]
    Transition(String),
}

impl EngineError {
    /// Retry timing established by render admission or a transport response.
    /// Other failures require a caller policy.
    pub fn retry_schedule(&self) -> Option<RetrySchedule> {
        match self {
            Self::Deferred(at)
            | Self::Transport(TransportError::FloodWait(at) | TransportError::QuotaWait(at)) => {
                Some(RetrySchedule::At(*at))
            }
            _ => None,
        }
    }
}

/// Operator/application reconciliation after checking Telegram's actual state.
/// `NotDelivered` is an explicit assertion that replay is safe, not a retry hint.
pub enum DeliveryResolution {
    DeliveredWidget {
        remote: RemoteMessage,
        widget: crate::widget::Id,
    },
    Delivered(RemoteMessage),
    /// Authoritatively confirmed poll delivery, including its durable control ID.
    DeliveredPoll {
        remote: RemoteMessage,
        poll: crate::poll::Id,
    },
    NotDelivered,
}

impl From<StoreError> for EngineError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::ProposalExpired => Self::ProposalExpired,
            error => Self::Store(error),
        }
    }
}

impl From<crate::rate::Error> for EngineError {
    fn from(error: crate::rate::Error) -> Self {
        match error {
            crate::rate::Error::Cancelled => Self::Cancelled,
            error => Self::Rate(error),
        }
    }
}

enum Reconciliation<'a> {
    Deletion {
        source: &'a crate::event::Envelope,
        ids: crate::deletion::ValidatedIds<'a>,
        application: crate::deletion::Application,
    },
    Delivery(OperationId, DeliveryResolution),
    Inline(Screen),
    WidgetIdentity(&'a crate::widget::Id),
    InlineEdit(Screen, u64, Option<crate::inbox::EventFence>),
    Adopt(
        Box<crate::adoption::Batch>,
        String,
        u64,
        Option<crate::inbox::EventFence>,
    ),
}

enum Finish {
    Release(u64),
    Dispatch {
        revision: u64,
        confirmed: drain::TerminalDispatch,
    },
    Save {
        revision: u64,
        effects: Option<CommitEffects>,
        network_free: Option<bool>,
    },
}

impl Finish {
    fn reconciliation(revision: u64, event_fence: Option<crate::inbox::EventFence>) -> Self {
        Self::Save {
            revision,
            effects: Some(CommitEffects {
                event_fence,
                ..Default::default()
            }),
            network_free: None,
        }
    }
}

#[derive(Default)]
struct CommitEffects {
    event_fence: Option<crate::inbox::EventFence>,
    draft: Option<(std::num::NonZeroI64, u64)>,
    jobs: Vec<crate::scheduler::Mutation>,
    stream_frame: Option<StreamCheckpoint>,
    cutoff: Option<Instant>,
}

impl CommitEffects {
    fn changes_inbox(&self) -> bool {
        self.stream_frame.is_some() || !self.jobs.is_empty()
    }

    fn needs_inbox(&self) -> bool {
        self.draft.is_some() || self.changes_inbox()
    }

    fn apply(
        &self,
        engine: &Engine,
        inbox: &mut crate::inbox::Partition,
    ) -> Result<(), StoreError> {
        if let Some(frame) = self.stream_frame
            && self.event_fence.is_some()
        {
            inbox.queue[0].stream_frame = Some(frame);
        }
        engine.apply_jobs(inbox, &self.jobs)
    }
}

enum RunPolicy {
    Transition {
        expected: Option<u64>,
        cutoff: Option<Instant>,
    },
    DraftFrame {
        expected: u64,
        max_bytes: usize,
    },
    StreamFrame {
        expected: u64,
        max_bytes: usize,
        advance: bool,
        write: Option<FrameWrite>,
    },
    ResumeStream(StreamCheckpoint),
    CampaignRecipient([u8; 32]),
}

impl RunPolicy {
    fn frame_limit(&self) -> Option<usize> {
        match self {
            Self::DraftFrame { max_bytes, .. } | Self::StreamFrame { max_bytes, .. } => {
                Some(*max_bytes)
            }
            _ => None,
        }
    }
}

enum ScreenCheck {
    Validate,
    Validated,
    EditedFrame(usize),
}

fn check_proposal_deadline(cutoff: Option<Instant>) -> Result<(), EngineError> {
    if cutoff.is_some_and(|cutoff| Instant::now() >= cutoff) {
        Err(EngineError::ProposalExpired)
    } else {
        Ok(())
    }
}

pub(crate) enum CampaignRecipientOutcome {
    Delivered,
    Refused { partial: bool, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CampaignDelivery {
    intent: [u8; 32],
    generation: u64,
    refusal: Option<CampaignRefusal>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct CampaignRefusal {
    operation: OperationId,
    attempts: u32,
    partial: bool,
    reason: String,
}

impl CampaignDelivery {
    fn corrupt() -> StoreError {
        StoreError::Corrupt("invalid campaign recipient receipt".into())
    }

    fn read(state: &State, intent: [u8; 32]) -> Result<Option<&Self>, StoreError> {
        let Some(receipt) = &state.campaign_delivery else {
            return Ok(None);
        };
        if receipt.intent != intent || receipt.generation != state.generation {
            return Err(StoreError::Invalid(
                "campaign recipient no longer owns this render intent".into(),
            ));
        }
        if state.desired.is_none() {
            return Err(Self::corrupt());
        }
        if let Some(refusal) = &receipt.refusal
            && (!state.pending.front().is_some_and(|head| {
                head.id == refusal.operation
                    && head.generation == receipt.generation
                    && head.delivery == DeliveryState::Ready
                    && head.attempts == refusal.attempts
                    && refusal.attempts > 0
                    && matches!(head.planned.action, Action::Send { .. })
            }) || refusal.partial == state.observed.is_empty()
                || refusal
                    .reason
                    .chars()
                    .nth(crate::broadcast::MAX_FAILURE_REASON_CHARS)
                    .is_some())
        {
            return Err(Self::corrupt());
        }
        Ok(Some(receipt))
    }

    fn write_intent(state: &mut State, intent: [u8; 32]) {
        state.campaign_delivery = Some(Self {
            intent,
            generation: state.generation,
            refusal: None,
        });
    }

    fn write_refusal(state: &mut State, refusal: CampaignRefusal) -> Result<(), StoreError> {
        let receipt = state.campaign_delivery.as_mut().ok_or_else(Self::corrupt)?;
        receipt.refusal = Some(refusal);
        Ok(())
    }
}

#[derive(Clone)]
pub struct Engine {
    repository: Repository,
    transport: Arc<dyn Transport>,
    config: EngineConfig,
    clock: Clock,
    rate: Arc<RateController>,
}

impl Engine {
    pub fn new(store: Arc<dyn Store>, transport: Arc<dyn Transport>) -> Self {
        Self {
            repository: Repository::new(store.clone()),
            transport,
            config: EngineConfig::default(),
            clock: Clock::new(),
            rate: Arc::new(RateController::persistent(store)),
        }
    }

    /// Check that render deadlines can be used before enabling this configuration.
    pub fn configured(mut self, config: EngineConfig) -> Result<Self, EngineError> {
        crate::scheduler::validate_limits(&config.job_limits)?;
        if config.lease_duration.as_millis() > u128::from(u64::MAX) {
            return Err(EngineError::Configuration(
                "render lease duration is too large".into(),
            ));
        }
        if self.clock.deadline_after_wide(config.lease_duration) > u128::from(u64::MAX) {
            return Err(EngineError::Configuration(
                "render lease deadline exceeds the stored millisecond range".into(),
            ));
        }
        let now = tokio::time::Instant::now();
        if config.lease_duration < Duration::from_millis(30)
            || config.request_timeout.is_zero()
            || now.checked_add(config.request_timeout).is_none()
            || now.checked_add(config.lease_duration / 3).is_none()
            || config.max_attempts == 0
            || config.history_limit == 0
            || config.transition_receipts == 0
            || config.adoption_receipts == 0
            || config.adoption_receipts > crate::adoption::MAX_RECEIPTS
        {
            return Err(EngineError::Configuration(
                "invalid render lease, timeout, attempt count or retention bounds".into(),
            ));
        }
        self.config = config;
        Ok(self)
    }

    fn request_deadline(&self) -> Result<tokio::time::Instant, EngineError> {
        tokio::time::Instant::now()
            .checked_add(self.config.request_timeout)
            .ok_or_else(|| {
                EngineError::Configuration("render request deadline is out of range".into())
            })
    }

    pub(crate) fn storage_budget(&self, reason: &'static str) -> Result<StorageBudget, StoreError> {
        StorageBudget::new(self.config.request_timeout, reason)
    }

    pub(crate) fn apply_jobs(
        &self,
        inbox: &mut crate::inbox::Partition,
        jobs: &[crate::scheduler::Mutation],
    ) -> Result<(), StoreError> {
        if !jobs.is_empty() {
            crate::scheduler::apply(inbox, jobs, &self.config.job_limits)?;
        }
        Ok(())
    }

    pub(crate) fn retain_event(&self, state: &mut State, id: EventId) {
        state.applied_events.push_back(id);
        while state.applied_events.len() > self.config.transition_receipts {
            state.applied_events.pop_front();
        }
    }

    async fn release_render(&self, scope: &Scope, lease: LeaseToken) -> Result<(), StoreError> {
        let budget = self.storage_budget("render lease release timed out")?;
        self.repository
            .release_with(scope, lease, Some(budget))
            .await
    }

    pub fn repository(&self) -> &Repository {
        &self.repository
    }

    #[cfg(feature = "security")]
    pub(crate) fn clock(&self) -> &Clock {
        &self.clock
    }

    pub fn with_rate_controller(mut self, rate: Arc<RateController>) -> Self {
        self.rate = rate;
        self
    }

    /// Share with HTTP clients and draft controllers using this engine's bot(s).
    pub fn rate_controller(&self) -> &Arc<RateController> {
        &self.rate
    }

    /// Inherit the current rendering policy. Use [`Transition::managed`]
    /// through [`Engine::transition`] when navigating to a managed menu.
    pub async fn render(
        &self,
        scope: &Scope,
        screen: Screen,
        expected_generation: Option<u64>,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        self.transition(
            scope,
            Transition::update_current(screen),
            expected_generation,
            cancel,
        )
        .await
    }

    /// The recipient lives outside the inbox claim's scope. Keep its own
    /// journal and return cooldowns to the worker that authorized dispatch.
    pub(crate) async fn render_campaign_recipient(
        &self,
        scope: &Scope,
        screen: Screen,
        intent: [u8; 32],
        cancel: &CancellationToken,
    ) -> Result<CampaignRecipientOutcome, EngineError> {
        let (_, mut state) = self
            .run_with_revision(
                scope,
                Some(Transition::update_current(screen)),
                RunPolicy::CampaignRecipient(intent),
                None,
                None,
                cancel,
            )
            .await?;
        let receipt = state
            .campaign_delivery
            .take()
            .ok_or_else(CampaignDelivery::corrupt)?;
        Ok(match receipt.refusal {
            None => CampaignRecipientOutcome::Delivered,
            Some(CampaignRefusal {
                partial, reason, ..
            }) => CampaignRecipientOutcome::Refused { partial, reason },
        })
    }

    /// Cancellation prevents new render attempts. A started transport attempt
    /// can still complete within its request timeout, and a fully settled
    /// transition can succeed even if cancellation arrived during the attempt.
    pub async fn transition(
        &self,
        scope: &Scope,
        transition: Transition,
        expected_generation: Option<u64>,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        self.transition_with_revision(scope, transition, expected_generation, cancel)
            .await
            .map(|(_, state)| state)
    }

    /// Return the exact application revision of the result, not a later read
    /// that might observe identical state written by a different transition.
    pub(crate) async fn transition_with_revision(
        &self,
        scope: &Scope,
        transition: Transition,
        expected_generation: Option<u64>,
        cancel: &CancellationToken,
    ) -> Result<(u64, State), EngineError> {
        self.run_with_revision(
            scope,
            Some(transition),
            RunPolicy::Transition {
                expected: expected_generation,
                cutoff: None,
            },
            None,
            None,
            cancel,
        )
        .await
    }

    pub(crate) async fn transition_stream_frame(
        &self,
        scope: &Scope,
        frame: BoundedFrame,
        current_generation: u64,
        advance: bool,
        bound: Option<(crate::inbox::EventFence, FrameWrite)>,
        cancel: &CancellationToken,
    ) -> Result<u64, EngineError> {
        let (screen, max_bytes) = frame.into_parts();
        let mut transition = Transition::update_current(screen);
        let write = bound.map(|(fence, write)| {
            transition.event_fence = Some(fence);
            write
        });
        self.run_with_revision(
            scope,
            Some(transition),
            RunPolicy::StreamFrame {
                expected: current_generation,
                max_bytes,
                advance,
                write,
            },
            None,
            None,
            cancel,
        )
        .await
        .map(|(_, state)| state.generation)
    }

    pub(crate) async fn resume_stream_frame(
        &self,
        scope: &Scope,
        fence: crate::inbox::EventFence,
        frame: StreamCheckpoint,
        cancel: &CancellationToken,
    ) -> Result<(), EngineError> {
        let transition = Transition {
            event_fence: Some(fence),
            ..Default::default()
        };
        self.run_with_revision(
            scope,
            Some(transition),
            RunPolicy::ResumeStream(frame),
            None,
            None,
            cancel,
        )
        .await
        .map(|_| ())
    }

    /// Commit a proposal based on one loaded application revision. A committed
    /// event receipt takes precedence over a stale proposal, which is not reapplied.
    pub async fn transition_from(
        &self,
        snapshot: ScopeSnapshot,
        transition: Transition,
        expected_generation: Option<u64>,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        self.transition_from_before(snapshot, transition, expected_generation, None, cancel)
            .await
    }

    pub(crate) async fn transition_from_before(
        &self,
        snapshot: ScopeSnapshot,
        transition: Transition,
        expected: Option<u64>,
        cutoff: Option<Instant>,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        self.transition_from_policy(
            snapshot,
            transition,
            RunPolicy::Transition { expected, cutoff },
            cancel,
        )
        .await
    }

    pub(crate) async fn transition_draft_frame(
        &self,
        snapshot: ScopeSnapshot,
        mut transition: Transition,
        frame: BoundedFrame,
        expected: u64,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        let (screen, max_bytes) = frame.into_parts();
        transition.screen = Some(screen);
        self.transition_from_policy(
            snapshot,
            transition,
            RunPolicy::DraftFrame {
                expected,
                max_bytes,
            },
            cancel,
        )
        .await
    }

    async fn transition_from_policy(
        &self,
        snapshot: ScopeSnapshot,
        transition: Transition,
        policy: RunPolicy,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        let (scope, initial) = self
            .repository
            .take_snapshot(snapshot, transition.expected_revision)?;
        if initial.replay_only && transition.event_id.is_none() {
            return Err(StoreError::Conflict.into());
        }
        self.run_with_revision(
            &scope,
            Some(transition),
            policy,
            None,
            Some(initial),
            cancel,
        )
        .await
        .map(|(_, state)| state)
    }

    /// Resume durable work using its original operation IDs. A transport that
    /// cannot deduplicate sends will stop on uncertain sends rather than duplicate them.
    /// Cancellation has the same semantics as in [`Self::transition`].
    pub async fn recover(
        &self,
        scope: &Scope,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        self.run(scope, None, None, None, None, cancel).await
    }

    /// Record external evidence for the front uncertain send. This makes no
    /// network calls; call `recover` afterwards to continue remaining work.
    pub async fn resolve_send(
        &self,
        scope: &Scope,
        operation: OperationId,
        resolution: DeliveryResolution,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        self.run(
            scope,
            None,
            None,
            Some(Reconciliation::Delivery(operation, resolution)),
            None,
            cancel,
        )
        .await
    }

    /// Adopt the known current content of an existing inline result. The caller
    /// supplies evidence (for example its own chosen inline result); no network
    /// request is made and existing managed state is never overwritten.
    pub async fn initialize_inline(
        &self,
        scope: &Scope,
        current: Screen,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        current.validate().map_err(PlanError::from)?;
        let (Target::Inline { id }, [message]) = (&scope.target, current.messages.as_slice())
        else {
            return Err(EngineError::Resolution(
                "inline initialization requires an inline scope and exactly one existing message"
                    .into(),
            ));
        };
        message.validate_context(scope).map_err(PlanError::from)?;
        if let Content::Widget(widget) = &message.content {
            if let Some(protocol) = self.transport.media_protocol() {
                widget
                    .validate_protocol(protocol)
                    .map_err(PlanError::from)?;
            }
            self.transport.validate(
                scope,
                ActionBatch::single(ActionRef::Adopt {
                    remote: &RemoteMessage::Inline(id.clone()),
                    message,
                }),
            )?;
        }
        self.run(
            scope,
            None,
            None,
            Some(Reconciliation::Inline(current)),
            None,
            cancel,
        )
        .await
    }

    /// Merge confirmed deliveries with a settled screen under its render lease.
    /// The revision comes from `repository().load(batch.scope())`. Replaying the
    /// same import returns current state even after later edits or deletion.
    /// No Telegram request is made, including on replay with pending work.
    pub async fn adopt(
        &self,
        batch: crate::adoption::Batch,
        screen_id: impl Into<String>,
        expected_revision: u64,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        self.adopt_with(batch, screen_id.into(), expected_revision, None, cancel)
            .await
    }

    /// Adoption from an inbox handler; the event claim is checked again in the
    /// same atomic commit as the imported state and replay receipt.
    pub async fn adopt_fenced(
        &self,
        batch: crate::adoption::Batch,
        screen_id: impl Into<String>,
        expected_revision: u64,
        fence: crate::inbox::EventFence,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        self.adopt_with(
            batch,
            screen_id.into(),
            expected_revision,
            Some(fence),
            cancel,
        )
        .await
    }

    async fn adopt_with(
        &self,
        batch: crate::adoption::Batch,
        screen_id: String,
        expected_revision: u64,
        fence: Option<crate::inbox::EventFence>,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        if self
            .transport
            .media_protocol()
            .is_some_and(|p| p != batch.protocol())
        {
            return Err(
                crate::adoption::Error("receipt and renderer use different protocols").into(),
            );
        }
        let scope = batch.scope().clone();
        self.run(
            &scope,
            None,
            None,
            Some(Reconciliation::Adopt(
                Box::new(batch),
                screen_id,
                expected_revision,
                fence,
            )),
            None,
            cancel,
        )
        .await
    }

    async fn run(
        &self,
        scope: &Scope,
        desired: Option<Transition>,
        expected: Option<u64>,
        resolution: Option<Reconciliation<'_>>,
        initial: Option<ClaimSnapshot>,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        self.run_with_revision(
            scope,
            desired,
            RunPolicy::Transition {
                expected,
                cutoff: None,
            },
            resolution,
            initial,
            cancel,
        )
        .await
        .map(|(_, state)| state)
    }

    async fn run_with_revision(
        &self,
        scope: &Scope,
        desired: Option<Transition>,
        policy: RunPolicy,
        resolution: Option<Reconciliation<'_>>,
        initial: Option<ClaimSnapshot>,
        cancel: &CancellationToken,
    ) -> Result<(u64, State), EngineError> {
        let scope_validation = scope
            .validate()
            .map_err(PlanError::from)
            .map_err(EngineError::from);
        if let Some(transition) = &desired {
            let reject = |error| {
                log_plan_rejection(
                    scope,
                    transition.screen.as_ref(),
                    requested_policy(transition),
                    None,
                    &error,
                );
                error
            };
            scope_validation.map_err(reject)?;
            // Bounded frames already carry structural validation.
            if let Some(screen) = &transition.screen
                && policy.frame_limit().is_none()
            {
                screen
                    .validate()
                    .map_err(PlanError::from)
                    .map_err(EngineError::from)
                    .map_err(reject)?;
            }
            if transition.data.keys().any(|k| !valid_data_key(k))
                || transition
                    .workflow
                    .as_ref()
                    .is_some_and(|(key, stored)| !valid_data_key(key) || !stored.valid_metadata())
                || transition
                    .event_id
                    .as_ref()
                    .is_some_and(|id| id.0.is_empty() || id.0.len() > 256)
                || (transition.navigation == Navigation::Back && transition.screen.is_some())
                || (transition.navigation == Navigation::Push && transition.screen.is_none())
                || (transition.rendering.is_some()
                    && (transition.screen.is_none() || transition.navigation != Navigation::Stay))
                || (!transition.release_retained.is_empty()
                    && (transition.rendering != Some(crate::rendering::Request::Managed)
                        || transition.navigation != Navigation::Stay))
            {
                return Err(reject(EngineError::Transition(
                    "invalid keys, navigation or release target".into(),
                )));
            }
        } else {
            scope_validation?;
        }
        if cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        let ttl = self.config.lease_duration;
        let claim_budget = self.storage_budget("render lease acquisition timed out")?;
        let (grant, claimed) = self
            .repository
            .claim_record_using(
                scope,
                Uuid::new_v4(),
                LeaseTiming {
                    clock: &self.clock,
                    ttl,
                },
                initial,
                desired
                    .as_ref()
                    .and_then(|transition| transition.event_id.as_ref()),
                (claim_budget, (cancel, || EngineError::Cancelled)),
            )
            .await?;
        let lease = grant.token;
        let eligible = if cancel.is_cancelled() {
            Err(EngineError::Cancelled)
        } else {
            claim_budget.check().map_err(EngineError::from)
        };
        if let Err(error) = eligible {
            // Only an acknowledged claim supplies a token for cleanup.
            let _ = self.release_render(scope, lease).await;
            return Err(error);
        }
        let work_cancel = cancel.child_token();
        let stop = CancellationToken::new();
        let guard = stop.clone().drop_guard();
        let repository = self.repository.clone();
        let owned_scope = scope.clone();
        let clock = self.clock.clone();
        let work = work_cancel.clone();
        let io_timeout = self.config.request_timeout;
        let heartbeat = AbortOnDropHandle::new(tokio::spawn(async move {
            let result = repository
                .maintain_lease(&owned_scope, grant, &clock, ttl, io_timeout, &stop)
                .await;
            if let Err(error) = &result {
                tracing::warn!(error_code = error.code(), "render lease renewal failed");
                work.cancel();
            }
            result
        }));
        let result = self
            .run_owned(
                scope,
                (lease, claimed),
                desired,
                policy,
                resolution,
                &work_cancel,
            )
            .await;
        drop(guard);
        let result = match (result, heartbeat.await) {
            // A heartbeat failure blocks new work, not known delivery
            // evidence. Settlement still has to prove the original owner.
            (result @ Ok((_, Finish::Dispatch { .. })), _) | (result, Ok(Ok(()))) => result,
            (_, Ok(Err(error))) => Err(error.into()),
            (_, Err(_)) => {
                Err(StoreError::Unavailable("lease heartbeat task failed".into()).into())
            }
        };
        match result {
            Ok((
                marked,
                Finish::Dispatch {
                    revision,
                    confirmed,
                },
            )) => {
                match confirmed
                    .commit(self, scope, (lease, revision), &marked)
                    .await
                {
                    Ok(row) => {
                        if row.control.lease.is_some() {
                            self.release_render(scope, lease).await?;
                        }
                        Ok((row.control.state_revision, row.state))
                    }
                    Err(error) => {
                        let _ = self.release_render(scope, lease).await;
                        Err(error.into())
                    }
                }
            }
            Ok((
                state,
                Finish::Save {
                    revision,
                    effects,
                    network_free,
                },
            )) => {
                let committed = match self.storage_budget("render final save timed out") {
                    Ok(budget) => {
                        self.commit_render(
                            scope,
                            (lease, revision),
                            state,
                            (effects.as_ref(), true),
                            budget,
                            &work_cancel,
                        )
                        .await
                    }
                    Err(error) => Err(error.into()),
                };
                let (revision, state) = match committed {
                    Ok(committed) => committed,
                    Err(error) => {
                        // An unacknowledged CAS may already be durable.
                        let _ = self.release_render(scope, lease).await;
                        return Err(error);
                    }
                };
                if let Some(state_changed) = network_free {
                    log_network_free(scope, &state, state_changed, false);
                }
                // A committed job replacement may have cancelled this handler
                // before its acknowledgement arrived. Its state and release
                // remain durable, but the handler still observes cancellation.
                if effects.is_some() && work_cancel.is_cancelled() {
                    return Err(EngineError::Cancelled);
                }
                Ok((revision, state))
            }
            Ok((state, Finish::Release(revision))) => {
                self.release_render(scope, lease).await?;
                Ok((revision, state))
            }
            Err(error) => {
                let _ = self.release_render(scope, lease).await;
                Err(error)
            }
        }
    }

    async fn run_owned(
        &self,
        scope: &Scope,
        (lease, claimed): (LeaseToken, RecordProposal),
        desired: Option<Transition>,
        policy: RunPolicy,
        resolution: Option<Reconciliation<'_>>,
        cancel: &CancellationToken,
    ) -> Result<(State, Finish), EngineError> {
        let record = claimed.view();
        let mut revision = record.state_revision;
        let event_fence = desired
            .as_ref()
            .and_then(|transition| transition.event_fence);
        let fenced = event_fence.is_some();
        let campaign = match &policy {
            RunPolicy::CampaignRecipient(intent) => Some(*intent),
            _ => None,
        };
        let replacement = self.config.replacement;
        let cutoff = match &policy {
            RunPolicy::Transition { cutoff, .. } => *cutoff,
            _ => None,
        };
        let frame_limit = policy.frame_limit();
        let (expected, advance, replacement, defer, stream_write, stream_resume) = match policy {
            RunPolicy::Transition { expected, .. } => {
                (expected, false, replacement, fenced, None, None)
            }
            RunPolicy::DraftFrame { expected, .. } => {
                (Some(expected), false, replacement, fenced, None, None)
            }
            RunPolicy::StreamFrame {
                expected,
                advance,
                write,
                ..
            } => (Some(expected), advance, replacement, fenced, write, None),
            RunPolicy::ResumeStream(frame) => (None, false, replacement, true, None, Some(frame)),
            // The campaign retries a frozen recipient, not a newer screen.
            RunPolicy::CampaignRecipient(_) => (
                None,
                false,
                ReplacementPolicy::FinishPrevious,
                true,
                None,
                None,
            ),
        };
        let dispatch = if campaign.is_some() {
            DrainAdmission::CampaignRecipient
        } else {
            event_fence
                .filter(|_| stream_write.is_some() || stream_resume.is_some())
                .map_or_else(|| DrainAdmission::defer_if(defer), DrainAdmission::Stream)
        };
        let state = record.state;
        state.rendering.validate_target(&scope.target)?;
        crate::adoption::validate_state(state)?;
        validate_initialization(state)?;
        validate_edit_wave(state)?;
        if state.edit_wave != EditWave::Idle && !edit_wave::eligible_target(&scope.target) {
            return Err(
                StoreError::Corrupt("edit wave belongs to an ineligible target".into()).into(),
            );
        }
        validate_journal_operations(state)?;
        if state
            .observed
            .iter()
            .any(|old| !drain::remote_matches_target(scope, &old.message, &old.remote))
        {
            return Err(StoreError::Corrupt(
                "observed message belongs to another render target".into(),
            )
            .into());
        }
        if state.inline_initialization.is_some()
            && !matches!((&scope.target, &state.pending[0].planned.action),
                (Target::Inline { id }, Action::Edit { remote: RemoteMessage::Inline(remote), .. }) if id == remote)
        {
            return Err(StoreError::Corrupt(
                "initial inline edit belongs to another target".into(),
            )
            .into());
        }
        if let Some(Reconciliation::InlineEdit(screen, expected_revision, fence)) = resolution {
            if let Some(fence) = fence {
                record
                    .inbox
                    .authorize_commit(fence, None, self.clock.now())?;
            }
            return self
                .establish_owned(
                    scope,
                    lease,
                    revision,
                    claimed.into_state(),
                    screen,
                    expected_revision,
                    fence,
                    cutoff,
                    cancel,
                )
                .await;
        }
        if state.inline_initialization.is_some() && (desired.is_some() || resolution.is_some()) {
            return Err(EngineError::Resolution(
                "recover the initial inline edit before another transition".into(),
            ));
        }
        if state
            .observed
            .iter()
            .filter_map(|m| m.widget.as_ref())
            .any(|id| {
                self.transport
                    .media_protocol()
                    .is_some_and(|protocol| protocol != id.protocol())
            })
        {
            return Err(EngineError::Resolution(
                "stored widget identity and renderer use different protocols".into(),
            ));
        }
        if state.adoptions.iter().any(|p| {
            self.transport
                .media_protocol()
                .is_some_and(|protocol| protocol != p.protocol())
        }) {
            return Err(crate::adoption::Error(
                "stored adoption and renderer use different protocols",
            )
            .into());
        }
        let replayed = if let Some(transition) = &desired {
            if let Some(fence) = transition.event_fence {
                record.inbox.authorize_commit(
                    fence,
                    transition.event_id.as_ref(),
                    self.clock.now(),
                )?;
            }
            if let Some(id) = transition
                .event_id
                .as_ref()
                .filter(|id| state.applied_events.contains(id))
            {
                state.rendering.check_replay(transition.rendering, id)?;
                true
            } else {
                if transition
                    .expected_revision
                    .is_some_and(|expected| expected != revision)
                {
                    return Err(StoreError::Conflict.into());
                }
                if let Some(id) = transition.draft_id {
                    crate::draft::authorize(
                        scope,
                        record.inbox,
                        state.generation,
                        id,
                        transition.event_fence,
                    )?;
                }
                false
            }
        } else {
            false
        };
        if stream_write.is_some() || stream_resume.is_some() {
            // The fence above binds this to the same inbox occurrence, not
            // just an event ID that could be accepted again after retention.
            debug_assert!(fenced);
            let saved = record
                .inbox
                .queue
                .front()
                .and_then(|entry| entry.stream_frame);
            if let Some(frame) = stream_resume {
                if saved != Some(frame) {
                    return Err(StoreError::Conflict.into());
                }
                if state.generation != frame.generation {
                    return Err(EngineError::Stale {
                        expected: frame.generation,
                        actual: state.generation,
                    });
                }
            } else if stream_write
                .as_ref()
                .is_some_and(|write| saved != write.previous)
            {
                return Err(StoreError::Conflict.into());
            }
        }
        if let Some(Reconciliation::Adopt(_, _, _, Some(fence))) = &resolution {
            record
                .inbox
                .authorize_commit(*fence, None, self.clock.now())?;
        }
        if let Some(Reconciliation::Deletion {
            source,
            application:
                crate::deletion::Application {
                    fence: Some(fence), ..
                },
            ..
        }) = &resolution
        {
            deletion::require_source(record.inbox, *fence, self.clock.now(), source)?;
        }
        let campaign_replay = if let Some(intent) = campaign {
            match CampaignDelivery::read(state, intent)? {
                Some(receipt) if receipt.refusal.is_some() => {
                    return Ok((claimed.into_state(), Finish::Release(revision)));
                }
                Some(_) => true,
                None => {
                    if state.desired.is_some()
                        || !state.observed.is_empty()
                        || !state.pending.is_empty()
                        || state.needs_reconcile
                    {
                        return Err(StoreError::Invalid(
                            "broadcast recipient scope already contains other render work".into(),
                        )
                        .into());
                    }
                    false
                }
            }
        } else {
            false
        };
        let mut state = claimed.into_state();
        if replayed || stream_resume.is_some() || campaign_replay {
            let before = revision;
            let drained = self
                .drain(
                    scope,
                    lease,
                    &mut revision,
                    &mut state,
                    DrainMode::Recover(dispatch),
                    cancel,
                )
                .await?;
            if !drained.network {
                log_network_free(
                    scope,
                    &state,
                    revision != before || drained.finish.is_some(),
                    true,
                );
            }
            return Ok((state, drained.finish.unwrap_or(Finish::Release(revision))));
        }
        if let Some(Reconciliation::Adopt(batch, screen_id, expected_revision, fence)) = &resolution
        {
            let receipt = batch.receipt(screen_id)?;
            if receipt.replay(&state)? {
                return Ok((state, Finish::Release(revision)));
            }
            if revision != *expected_revision {
                return Err(StoreError::Conflict.into());
            }
            self.transport
                .validate(scope, ActionBatch::from_adoptions(batch.messages()))?;
            batch.merge(
                &mut state,
                screen_id.clone(),
                receipt,
                self.config.adoption_receipts,
            )?;
            state.generation = state
                .generation
                .checked_add(1)
                .ok_or_else(|| EngineError::Configuration("generation exhausted".into()))?;
            return Ok((state, Finish::reconciliation(revision, *fence)));
        }
        if let Some(Reconciliation::Deletion {
            ids, application, ..
        }) = &resolution
        {
            let changed = deletion::remove_observed(&mut state, revision, ids, *application)?;
            let finish = if changed {
                Finish::reconciliation(revision, application.fence)
            } else {
                Finish::Release(revision)
            };
            return Ok((state, finish));
        }
        if let Some(Reconciliation::WidgetIdentity(id)) = resolution {
            let finish = if widget::bind_identity(scope, &mut state, id)? {
                Finish::reconciliation(revision, None)
            } else {
                Finish::Release(revision)
            };
            return Ok((state, finish));
        }
        if let Some(Reconciliation::Inline(current)) = resolution {
            let (Target::Inline { id }, [message]) = (&scope.target, current.messages.as_slice())
            else {
                unreachable!("checked before claiming the render lease")
            };
            let source = match &message.content {
                Content::Widget(value) => Some(&value.source),
                _ => None,
            };
            let published_id = match source {
                Some(crate::widget::Source::Shared { id, .. }) => Some(id),
                _ => None,
            };
            let may_have_learned_id = matches!(
                source,
                Some(crate::widget::Source::New { definition, .. }) if definition.shared
            );
            if state.desired.as_ref() == Some(&current)
                && state.pending.is_empty()
                && matches!(
                    state.observed.as_slice(),
                    [ObservedMessage {
                        widget,
                        adopted: None,
                        poll: None,
                        remote: RemoteMessage::Inline(remote),
                        message: existing,
                    }] if remote == id && existing == message &&
                        (may_have_learned_id || widget.as_ref() == published_id)
                )
            {
                return Ok((state, Finish::Release(revision)));
            }
            if state.desired.is_some() || !state.observed.is_empty() || !state.pending.is_empty() {
                return Err(EngineError::Resolution(
                    "inline scope already has managed state".into(),
                ));
            }
            state.generation = state
                .generation
                .checked_add(1)
                .ok_or_else(|| EngineError::Configuration("generation exhausted".into()))?;
            state.observed.push(ObservedMessage {
                widget: published_id.cloned(),
                adopted: None,
                poll: None,
                remote: RemoteMessage::Inline(id.clone()),
                message: message.clone(),
            });
            state.desired = Some(current);
            return Ok((state, Finish::reconciliation(revision, None)));
        }
        if let Some(Reconciliation::Delivery(id, resolution)) = resolution {
            let pending = state
                .pending
                .front()
                .filter(|p| p.id == id && p.delivery != DeliveryState::Ready)
                .ok_or_else(|| {
                    EngineError::Resolution("operation is not the front uncertain send".into())
                })?;
            let Action::Send { message } = &pending.planned.action else {
                return Err(EngineError::Resolution(
                    "only sends need explicit delivery resolution".into(),
                ));
            };
            drain::validate_recovered_plan(
                scope,
                &state,
                ActionBatch::single(ActionRef::Send { message }),
            )?;
            let delivery = match resolution {
                DeliveryResolution::Delivered(remote) => Some((remote, None, None)),
                DeliveryResolution::DeliveredWidget { remote, widget } => {
                    Some((remote, None, Some(widget)))
                }
                DeliveryResolution::DeliveredPoll { remote, poll } => {
                    Some((remote, Some(poll), None))
                }
                DeliveryResolution::NotDelivered => None,
            };
            if let Some((remote, poll, widget)) = delivery {
                let protocol = self.transport.media_protocol();
                crate::widget::validate_receipt(&message.content, widget.as_ref(), protocol)
                    .map_err(|_| {
                        EngineError::Resolution(
                            "widget identity differs from delivery intent".into(),
                        )
                    })?;
                if !valid_delivery_poll(&message.content, poll.as_ref(), protocol) {
                    return Err(EngineError::Resolution(
                        "poll metadata differs from pending content or transport".into(),
                    ));
                }
                if !valid_delivery_remote(scope, &state, message, &remote) {
                    return Err(EngineError::Resolution(
                        "remote message is invalid, already tracked or reserved by an adoption"
                            .into(),
                    ));
                }
                self.transport.validate(
                    scope,
                    ActionBatch::single(ActionRef::Adopt {
                        remote: &remote,
                        message,
                    }),
                )?;
                let pending = state
                    .pending
                    .pop_front()
                    .expect("validated front operation");
                let Action::Send { message } = pending.planned.action else {
                    unreachable!("validated send operation")
                };
                state.observed.push(ObservedMessage {
                    widget,
                    adopted: None,
                    poll,
                    remote,
                    message,
                });
            } else {
                state.pending[0].delivery = DeliveryState::Ready;
            }
            return Ok((state, Finish::reconciliation(revision, None)));
        }
        if let Some(expected) = expected
            && expected != state.generation
        {
            return Err(EngineError::Stale {
                expected,
                actual: state.generation,
            });
        }
        let Some(transition) = desired else {
            let drained = self
                .drain(
                    scope,
                    lease,
                    &mut revision,
                    &mut state,
                    DrainMode::Recover(DrainAdmission::Wait),
                    cancel,
                )
                .await?;
            return Ok((state, drained.finish.unwrap_or(Finish::Release(revision))));
        };
        check_proposal_deadline(cutoff)?;
        // Replay ignores replacement data. A fresh proposal must fit before
        // settling the old journal or preparing any new transport effects.
        transition
            .data
            .values()
            .flatten()
            .try_for_each(validate_state_data_value)?;
        let ownership = state
            .rendering
            .decide(transition.rendering, transition.event_id.as_ref())?;
        ownership.cursor.validate_target(&scope.target)?;
        let policy = state.rendering.policy();
        let problem = if transition.navigation != Navigation::Stay
            && policy != crate::rendering::Policy::Managed
        {
            Some("navigation requires a managed viewport")
        } else if transition.navigation == Navigation::Back && state.history.is_empty() {
            Some("navigation history is empty")
        } else if !transition.release_retained.is_empty()
            && (policy != crate::rendering::Policy::Managed
                || !matches!(scope.target, Target::Chat { .. }))
        {
            Some("release requires an already managed chat viewport")
        } else {
            None
        };
        if let Some(problem) = problem {
            let error = EngineError::Transition(problem.into());
            log_plan_rejection(
                scope,
                transition.screen.as_ref(),
                policy_name(policy),
                None,
                &error,
            );
            return Err(error);
        }
        let replace_unrebuildable = ownership.retire
            || transition.screen.is_some()
            || transition.navigation == Navigation::Back;
        let mut superseded = transition.release_retained.is_empty()
            && !ownership.retire
            && replacement == ReplacementPolicy::SupersedeReady
            && state
                .pending
                .iter()
                .all(|p| p.delivery == DeliveryState::Ready)
            && (!state.pending.is_empty() || state.needs_reconcile);
        let before = revision;
        let previous_network = if superseded {
            state.pending.clear();
            // A wave orders recovery, but a newer intent can replace it
            // once every surviving operation is definitely unaccepted.
            state.edit_wave = EditWave::Idle;
            state.needs_reconcile = false;
            false
        } else {
            // An uncertain operation must be resolved before a newer transition.
            let drained = self
                .drain(
                    scope,
                    lease,
                    &mut revision,
                    &mut state,
                    DrainMode::Settle {
                        admission: dispatch,
                        replace_unrebuildable,
                    },
                    cancel,
                )
                .await?;
            if drained.blocked_reconciliation {
                state.needs_reconcile = false;
                superseded = true;
            }
            drained.network
        };
        let mut state_changed = revision != before;
        check_proposal_deadline(cutoff)?;
        // The previous journal has settled. This releases render ownership,
        // leaving those Telegram messages intact, before planning the new turn.
        if ownership.retire {
            state.observed.clear();
            state.desired = None;
            state.history.clear();
        }
        if !transition.release_retained.is_empty() {
            detach_retained(&mut state, &transition.release_retained).map_err(|(key, error)| {
                log_plan_rejection(
                    scope,
                    transition.screen.as_ref(),
                    "managed",
                    Some(key),
                    &error,
                );
                error
            })?;
        }
        let mut changed = advance
            || state.rendering != ownership.cursor
            || transition.navigation != Navigation::Stay
            || !transition.jobs.is_empty()
            || !transition.release_retained.is_empty();
        state.rendering = ownership.cursor;
        // Only caller-supplied screens contain mutable inputs. History and
        // the current desired screen already carry their committed identities.
        let (incoming, screen_check) = if let Some(mut screen) = transition.screen {
            let mut input = ScreenPreparation::new(&mut screen);
            self.prepare_before(
                cancel,
                cutoff,
                "media preparation deadline elapsed; intent was not committed",
                self.transport.prepare(scope, &mut input),
            )
            .await?;
            let check = if input.was_edited() {
                frame_limit.map_or(ScreenCheck::Validate, ScreenCheck::EditedFrame)
            } else {
                ScreenCheck::Validated
            };
            (Some(screen), check)
        } else {
            (None, ScreenCheck::Validate)
        };
        check_proposal_deadline(cutoff)?;
        let reuse_current = transition.navigation == Navigation::Stay && incoming.is_none();
        let screen = match transition.navigation {
            Navigation::Back => state.history.pop(),
            Navigation::Push => {
                if let Some(previous) = state.desired.take() {
                    let evict = state
                        .history
                        .len()
                        .saturating_sub(self.config.history_limit - 1);
                    if evict > 0 {
                        state.history.drain(..evict);
                    }
                    state.history.push(previous);
                }
                incoming
            }
            Navigation::Stay => incoming,
        };
        for (key, value) in transition.data {
            let Some(value) = value else {
                changed |= state.data.remove(&key).is_some();
                continue;
            };
            let entry = state.data.entry(key);
            if !changed
                && matches!(&entry, Entry::Occupied(slot) if json_values_equal(slot.get(), &value))
            {
                continue;
            }
            entry.insert_entry(value);
            changed = true;
        }
        if let Some(progress) = transition.broadcast
            && state.broadcast.as_ref() != Some(&progress)
        {
            state.broadcast = Some(progress);
            changed = true;
        }
        if let Some((key, workflow)) = transition.workflow {
            let entry = state.workflows.entry(key);
            if changed
                || !matches!(&entry, Entry::Occupied(slot) if slot.get().equivalent(&workflow))
            {
                entry.insert_entry(workflow);
                changed = true;
            }
        }
        let desired = if reuse_current {
            state.desired.as_ref()
        } else {
            changed = changed || state.desired != screen;
            screen.as_ref()
        };
        let plan = self.plan_screen(scope, &state, desired, screen_check)?;
        check_proposal_deadline(cutoff)?;
        if transition.draft_id.is_some()
            && !plan
                .actions
                .iter()
                .any(|action| matches!(action.action, Action::Send { .. }))
        {
            return Err(EngineError::Transition(
                "final screen must send a new message to replace the temporary preview".into(),
            ));
        }
        state_changed |= changed || superseded || !plan.actions.is_empty();
        if !superseded
            && !changed
            && transition.event_id.is_none()
            && stream_write.is_none()
            && plan.actions.is_empty()
        {
            if !previous_network {
                log_network_free(scope, &state, state_changed, false);
            }
            return Ok((state, Finish::Release(revision)));
        }
        if !plan.actions.is_empty() {
            self.preflight(scope, plan.action_batch(), cancel, cutoff)
                .await
                .inspect_err(|error| {
                    log_plan_rejection(
                        scope,
                        desired,
                        policy_name(state.rendering.policy()),
                        None,
                        error,
                    );
                })?;
        }
        let draft = transition.draft_id.map(|id| (id, state.generation));
        if changed {
            state.generation = state
                .generation
                .checked_add(1)
                .ok_or_else(|| EngineError::Configuration("generation exhausted".into()))?;
        }
        if let Some(intent) = campaign {
            // Bind any refusal or later recovery to this exact render intent.
            CampaignDelivery::write_intent(&mut state, intent);
        }
        if !reuse_current {
            state.desired = screen;
        }
        if plan
            .actions
            .iter()
            .all(|planned| matches!(planned.action, Action::Adopt { .. }))
        {
            // The previous journal is settled. These actions change only
            // local observations and can commit with the transition itself.
            let mut observations = ObservedCursor::default();
            for action in plan.actions {
                apply_confirmed(&mut state, &mut observations, action.action, None);
            }
        } else {
            state.pending = journal(plan, state.generation);
        }
        if let Some(id) = transition.event_id {
            self.retain_event(&mut state, id);
        }
        if cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        let effects = CommitEffects {
            event_fence: transition.event_fence,
            draft,
            jobs: transition.jobs,
            stream_frame: stream_write.map(|mut write| {
                write.next.generation = state.generation;
                write.next
            }),
            cutoff,
        };
        // No effect needs another checkpoint. Preserve the drain path when it
        // still has an active cooldown publication to perform.
        if state.pending.is_empty()
            && state.cooldown_until.as_millis() <= u128::from(self.clock.now())
        {
            return Ok((
                state,
                Finish::Save {
                    revision,
                    effects: Some(effects),
                    network_free: (!previous_network).then_some(state_changed),
                },
            ));
        }
        (revision, state) = self
            .save_intent(scope, (lease, revision), state, cancel, &effects)
            .await?;
        let drained = self
            .drain(
                scope,
                lease,
                &mut revision,
                &mut state,
                DrainMode::Prepared(dispatch),
                cancel,
            )
            .await?;
        if !(previous_network || drained.network) {
            log_network_free(scope, &state, state_changed, false);
        }
        Ok((state, drained.finish.unwrap_or(Finish::Release(revision))))
    }

    async fn save_intent(
        &self,
        scope: &Scope,
        authority: (LeaseToken, u64),
        state: State,
        cancel: &CancellationToken,
        effects: &CommitEffects,
    ) -> Result<(u64, State), EngineError> {
        let budget = self.storage_budget("render intent save timed out")?;
        let committed = self
            .commit_render(
                scope,
                authority,
                state,
                (Some(effects), false),
                budget,
                cancel,
            )
            .await?;
        budget.check()?;
        Ok(committed)
    }

    async fn commit_render(
        &self,
        scope: &Scope,
        authority: (LeaseToken, u64),
        state: State,
        (effects, release): (Option<&CommitEffects>, bool),
        budget: StorageBudget,
        cancel: &CancellationToken,
    ) -> Result<(u64, State), EngineError> {
        let bounds = (
            Some(budget),
            effects.map(|_| (cancel, (|| EngineError::Cancelled) as fn() -> _)),
            effects.and_then(|effects| effects.cutoff),
        );
        if let Some(effects) = effects.filter(|effects| effects.needs_inbox()) {
            self.repository
                .save_render_inbox(
                    scope,
                    authority,
                    state,
                    &self.clock,
                    RenderInboxEffects {
                        fence: effects.event_fence,
                        release,
                        inspect: effects.draft.map(|(id, generation)| {
                            move |inbox: InboxView<'_>, persisted_generation| {
                                if persisted_generation != generation {
                                    return Err(StoreError::Conflict);
                                }
                                crate::draft::authorize(
                                    scope,
                                    inbox,
                                    persisted_generation,
                                    id,
                                    effects.event_fence,
                                )
                            }
                        }),
                        update: effects.changes_inbox().then_some(
                            |inbox: &mut crate::inbox::Partition| effects.apply(self, inbox),
                        ),
                    },
                    bounds,
                )
                .await
        } else {
            self.repository
                .save_render_state(
                    scope,
                    authority,
                    state,
                    &self.clock,
                    (effects.and_then(|effects| effects.event_fence), release),
                    bounds,
                )
                .await
        }
    }

    async fn preflight(
        &self,
        scope: &Scope,
        actions: ActionBatch<'_>,
        cancel: &CancellationToken,
        cutoff: Option<Instant>,
    ) -> Result<(), EngineError> {
        let work = async {
            crate::transport::reject_local_files(
                actions
                    .iter()
                    .filter_map(ActionRef::message)
                    .flat_map(|message| message.content.media_items()),
            )?;
            self.transport.preflight(scope, actions).await
        };
        self.prepare_before(
            cancel,
            cutoff,
            "media preflight deadline elapsed; no render request was sent",
            work,
        )
        .await
    }

    async fn prepare_before(
        &self,
        cancel: &CancellationToken,
        cutoff: Option<Instant>,
        timeout_reason: &'static str,
        work: impl Future<Output = Result<(), TransportError>>,
    ) -> Result<(), EngineError> {
        let io_deadline = self.request_deadline()?;
        let proposal = cutoff.filter(|&cutoff| cutoff <= io_deadline);
        let deadline = proposal.unwrap_or(io_deadline);
        let expired = || {
            if proposal.is_some() {
                EngineError::ProposalExpired
            } else {
                TransportError::Retryable(timeout_reason.into()).into()
            }
        };
        // A hook may resolve in one poll after consuming the deadline. Keep
        // definite rejections, but never authorize new work on a late success.
        tokio::select! { biased;
            _ = cancel.cancelled() => return Err(EngineError::Cancelled),
            result = before_deadline(deadline, work) => result.ok_or_else(expired)??,
        };
        if cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(expired());
        }
        Ok(())
    }

    fn plan_screen(
        &self,
        scope: &Scope,
        state: &State,
        screen: Option<&Screen>,
        check: ScreenCheck,
    ) -> Result<Plan, EngineError> {
        let result = (|| {
            let plan = screen
                .map(|screen| {
                    if !matches!(check, ScreenCheck::Validated) {
                        screen.validate().map_err(PlanError::from)?;
                    }
                    if let ScreenCheck::EditedFrame(limit) = check {
                        BoundedFrame::check_size(screen, limit).map_err(|error| {
                            EngineError::Transition(format!("prepared frame: {error}"))
                        })?;
                    }
                    reconcile_validated(&state.observed, screen, None).map_err(EngineError::from)
                })
                .transpose()?
                .unwrap_or_default();
            let actions = plan.action_batch();
            crate::adoption::validate_sends(state, actions)?;
            if actions.is_empty() {
                // No preflight runs for a network-free plan, but the scope
                // must still belong to this adapter.
                self.transport.validate(scope, actions)?;
            }
            Ok(plan)
        })();
        if let Err(error) = &result {
            log_plan_rejection(
                scope,
                screen,
                policy_name(state.rendering.policy()),
                None,
                error,
            );
        }
        result
    }

    async fn execute(
        &self,
        scope: &Scope,
        state: &State,
        operation: &PendingOperation,
    ) -> Result<Option<crate::receipt::SendReceipt>, TransportError> {
        match &operation.planned.action {
            Action::Send { message } => {
                let mut receipt = self
                    .transport
                    .send_with_receipt(scope, operation.id, message)
                    .await?;
                let protocol = self.transport.media_protocol();
                crate::widget::validate_receipt(
                    &message.content,
                    receipt.widget.as_ref(),
                    protocol,
                )?;
                if !valid_delivery_remote(scope, state, message, &receipt.remote) {
                    return Err(TransportError::Uncertain(
                        "send returned an invalid, tracked or reserved remote message".into(),
                    ));
                }
                if !valid_delivery_poll(&message.content, receipt.poll.as_ref(), protocol) {
                    return Err(TransportError::Uncertain(
                        "send returned poll metadata that does not match its intent".into(),
                    ));
                }
                // Upload receipts are not part of render settlement.
                receipt.media = Vec::new();
                Ok(Some(receipt))
            }
            Action::Edit {
                remote,
                message,
                kind,
            } => self
                .transport
                .edit(scope, remote, message, *kind)
                .await
                .map(|()| None),
            Action::Delete { remote, .. } => {
                self.transport.delete(scope, remote).await.map(|()| None)
            }
            Action::Adopt { .. } => Ok(None),
        }
    }
}

fn valid_delivery_remote(
    scope: &Scope,
    state: &State,
    message: &Message,
    remote: &RemoteMessage,
) -> bool {
    drain::remote_matches_target(scope, message, remote)
        && !state.observed.iter().any(|m| &m.remote == remote)
        && !state
            .adoptions
            .iter()
            .any(|receipt| receipt.reserves(remote))
}

fn valid_delivery_poll(
    content: &Content,
    poll: Option<&crate::poll::Id>,
    protocol: Option<crate::receipt::Protocol>,
) -> bool {
    use crate::{poll::Id, receipt::Protocol};

    poll.is_none_or(|id| {
        matches!(content, Content::Poll(_))
            && id.validate().is_ok()
            && !matches!(
                (protocol, id),
                (Some(Protocol::Native), Id::BotApi(_)) | (Some(Protocol::BotApi), Id::Mtproto(_))
            )
    })
}

fn detach_retained<'a>(
    state: &mut State,
    keys: &'a [String],
) -> Result<(), (&'a str, EngineError)> {
    let mut selected = BTreeMap::new();
    for (index, key) in keys.iter().enumerate() {
        if !valid_data_key(key) || selected.insert(key.as_str(), (index, false)).is_some() {
            return Err((
                key,
                EngineError::Transition("invalid or duplicate retained release key".into()),
            ));
        }
    }
    for observed in &state.observed {
        let message = &observed.message;
        let Some((index, found)) = selected.get_mut(message.key.as_str()) else {
            continue;
        };
        let key = keys[*index].as_str();
        if *found {
            return Err((key, PlanError::DuplicateObservedKey(key.into()).into()));
        }
        if message.retention == Retention::Immutable {
            return Err((key, PlanError::Immutable(key.into()).into()));
        }
        if observed.adopted.is_some() {
            return Err((
                key,
                crate::adoption::Error("adopted messages cannot be released").into(),
            ));
        }
        let ordinary = match &message.content {
            Content::Text { .. }
            | Content::Rich(_)
            | Content::Location { .. }
            | Content::Contact(_)
            | Content::Venue(_)
            | Content::Media { .. }
            | Content::Poll(_) => true,
            Content::Geo(location) => location.live.is_none(),
            _ => false,
        };
        if !ordinary
            || message.retention != Retention::Retain
            || !matches!(observed.remote, RemoteMessage::Chat(id) if id.0 > 0)
            || observed.widget.is_some()
            || message.options.ephemeral.is_some()
            || message.options.suggested_post.is_some()
        {
            return Err((
                key,
                EngineError::Transition(
                    "release requires an ordinary retained chat message".into(),
                ),
            ));
        }
        *found = true;
    }
    if let Some((&key, _)) = selected.iter().find(|(_, (_, found))| !found) {
        return Err((
            key,
            EngineError::Transition("retained release key was not observed".into()),
        ));
    }
    state
        .observed
        .retain(|entry| !selected.contains_key(entry.message.key.as_str()));
    state.history.retain(|screen| {
        !screen
            .messages
            .iter()
            .any(|message| selected.contains_key(message.key.as_str()))
    });
    Ok(())
}

fn policy_name(policy: crate::rendering::Policy) -> &'static str {
    match policy {
        crate::rendering::Policy::Managed => "managed",
        crate::rendering::Policy::Conversation { .. } => "conversation",
    }
}

fn requested_policy(transition: &Transition) -> &'static str {
    match transition.rendering {
        Some(crate::rendering::Request::Managed) => "managed",
        Some(_) => "conversation",
        None if transition.navigation != Navigation::Stay => "managed",
        None => "current",
    }
}

fn log_plan_rejection(
    scope: &Scope,
    screen: Option<&Screen>,
    policy: &'static str,
    key: Option<&str>,
    error: &EngineError,
) {
    let (reason, error_key) = match error {
        EngineError::Adoption(_) | EngineError::Plan(PlanError::Adoption(_)) => ("adoption", None),
        EngineError::Plan(PlanError::RetainedWouldMove(key)) => {
            ("retained_would_move", Some(key.as_str()))
        }
        EngineError::Plan(PlanError::UnsendableLocation { key, .. }) => {
            ("unsendable_location", Some(key.as_str()))
        }
        EngineError::Plan(PlanError::Immutable(key)) => ("immutable", Some(key.as_str())),
        EngineError::Plan(PlanError::DuplicateObservedKey(key)) => {
            ("duplicate_observed_key", Some(key.as_str()))
        }
        EngineError::Plan(PlanError::Invalid(ValidationError::DuplicateKey(key))) => {
            ("invalid", Some(key.as_str()))
        }
        _ => ("invalid", None),
    };
    tracing::warn!(
        scope = scope_fingerprint(scope).as_deref(),
        screen_id = screen
            .map(|screen| screen.id.as_str())
            .filter(|id| valid_data_key(id))
            .map(tracing::field::debug),
        rendering_policy = policy,
        message_key = key
            .or(error_key)
            .filter(|id| valid_data_key(id))
            .map(tracing::field::debug),
        reason,
        "screen reconciliation rejected",
    );
}

fn log_network_free(scope: &Scope, state: &State, state_changed: bool, replayed: bool) {
    tracing::debug!(
        scope = scope_fingerprint(scope).as_deref(),
        screen_id = state
            .desired
            .as_ref()
            .map(|screen| screen.id.as_str())
            .filter(|id| valid_data_key(id))
            .map(tracing::field::debug),
        rendering_policy = policy_name(state.rendering.policy()),
        state_changed,
        replayed,
        network_operations = 0,
        "screen reconciliation has no network effects",
    );
}

fn journal(plan: Plan, generation: u64) -> std::collections::VecDeque<PendingOperation> {
    plan.actions
        .into_iter()
        .map(|planned| PendingOperation {
            id: OperationId::default(),
            generation,
            planned,
            delivery: DeliveryState::Ready,
            attempts: 0,
            last_error: None,
            not_before_ms: Deadline::default(),
        })
        .collect()
}

/// Render plans usually visit observations in display order. Keep the next
/// position as a hint, not authority: recovered edits can appear in any order.
#[derive(Clone, Copy, Default)]
struct ObservedCursor(usize);

impl ObservedCursor {
    fn find(&mut self, observed: &[ObservedMessage], remote: &RemoteMessage) -> Option<usize> {
        let start = self.0.min(observed.len());
        let (before, after) = observed.split_at(start);
        let matches = |entry: &ObservedMessage| &entry.remote == remote;
        let index = after
            .iter()
            .position(matches)
            .map(|index| start + index)
            .or_else(|| before.iter().position(matches))?;
        self.0 = index + 1;
        Some(index)
    }

    fn remove(&mut self, observed: &mut Vec<ObservedMessage>, remote: &RemoteMessage) {
        if let Some(index) = self.find(observed, remote) {
            observed.remove(index);
            self.0 = index;
        }
    }
}

fn apply_confirmed(
    state: &mut State,
    observations: &mut ObservedCursor,
    action: Action,
    sent: Option<crate::receipt::SendReceipt>,
) {
    match action {
        Action::Edit {
            remote, message, ..
        } if state.inline_initialization.take().is_some() => {
            // A confirmed full edit (including NotModified) establishes the observation.
            state.observed.push(ObservedMessage {
                widget: None,
                adopted: None,
                poll: None,
                remote,
                message,
            });
        }
        Action::Send { message } => {
            if let Some(receipt) = sent {
                state.observed.push(ObservedMessage {
                    widget: receipt.widget,
                    adopted: None,
                    poll: receipt.poll,
                    remote: receipt.remote,
                    message,
                });
            }
        }
        Action::Edit {
            remote, message, ..
        }
        | Action::Adopt { remote, message } => {
            if let Some(index) = observations.find(&state.observed, &remote) {
                state.observed[index].message = message;
            }
        }
        Action::Delete { remote, .. } => observations.remove(&mut state.observed, &remote),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulation::SimulatedTransport;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Clone, Copy)]
    enum Slow {
        Neither,
        Prepare,
        Preflight,
    }

    struct Hooks {
        simulation: SimulatedTransport,
        slow: Slow,
        validations: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Transport for Hooks {
        fn capabilities(&self) -> Capabilities {
            self.simulation.capabilities()
        }

        async fn prepare(
            &self,
            _: &Scope,
            _: &mut ScreenPreparation<'_>,
        ) -> Result<(), TransportError> {
            if matches!(self.slow, Slow::Prepare) {
                tokio::time::sleep(Duration::from_secs(12)).await;
            }
            Ok(())
        }

        fn validate(&self, scope: &Scope, actions: ActionBatch<'_>) -> Result<(), TransportError> {
            self.validations.fetch_add(1, Ordering::Relaxed);
            self.simulation.validate(scope, actions)
        }

        async fn preflight(
            &self,
            scope: &Scope,
            actions: ActionBatch<'_>,
        ) -> Result<(), TransportError> {
            self.validate(scope, actions)?;
            if matches!(self.slow, Slow::Preflight) {
                tokio::time::sleep(Duration::from_secs(12)).await;
            }
            Ok(())
        }

        async fn send(
            &self,
            scope: &Scope,
            id: OperationId,
            message: &Message,
        ) -> Result<RemoteMessage, TransportError> {
            self.simulation.send(scope, id, message).await
        }

        async fn edit(
            &self,
            scope: &Scope,
            remote: &RemoteMessage,
            message: &Message,
            kind: EditKind,
        ) -> Result<(), TransportError> {
            self.simulation.edit(scope, remote, message, kind).await
        }

        async fn delete(
            &self,
            scope: &Scope,
            remote: &RemoteMessage,
        ) -> Result<(), TransportError> {
            self.simulation.delete(scope, remote).await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fresh_render_hooks_honor_the_earliest_cutoff_before_journaling() {
        let scope = Scope::private(BotId(1), UserId(2));
        let cancel = CancellationToken::new();
        for stage in [Slow::Prepare, Slow::Preflight, Slow::Neither] {
            for cutoff_secs in [1, 8] {
                let hooks = Arc::new(Hooks {
                    simulation: SimulatedTransport::default(),
                    slow: stage,
                    validations: AtomicUsize::new(0),
                });
                let engine = Engine::new(Arc::new(MemoryStore::default()), hooks.clone())
                    .configured(EngineConfig {
                        request_timeout: Duration::from_secs(3),
                        ..Default::default()
                    })
                    .unwrap();
                let initial = engine.repository().load_snapshot(&scope).await.unwrap();
                let start = Instant::now();
                let result = engine
                    .transition_from_before(
                        initial,
                        Transition::update_current(Screen::text("next", "content")),
                        Some(0),
                        Some(start + Duration::from_secs(cutoff_secs)),
                        &cancel,
                    )
                    .await;

                let elapsed = start.elapsed();
                match (stage, cutoff_secs) {
                    (Slow::Neither, _) => {
                        assert_eq!(result.unwrap().generation, 1);
                        assert_eq!(hooks.simulation.call_count().unwrap(), 1);
                    }
                    (_, 1) => {
                        assert!(matches!(result, Err(EngineError::ProposalExpired)));
                        assert!(
                            (Duration::from_secs(1)..Duration::from_millis(1002))
                                .contains(&elapsed)
                        );
                    }
                    _ => {
                        assert!(matches!(
                            result,
                            Err(EngineError::Transport(TransportError::Retryable(_)))
                        ));
                        assert!(
                            (Duration::from_secs(3)..Duration::from_millis(3002))
                                .contains(&elapsed)
                        );
                    }
                }
                let calls = usize::from(!matches!(stage, Slow::Prepare));
                assert_eq!(hooks.validations.load(Ordering::Relaxed), calls);
                if !matches!(stage, Slow::Neither) {
                    let after = engine.repository().load_snapshot(&scope).await.unwrap();
                    assert!(after.state().desired.is_none() && after.state().pending.is_empty());
                    assert!(after.view().lease.is_none());
                    assert_eq!(hooks.simulation.call_count().unwrap(), 0);
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stale_snapshot_replays_a_new_receipt_but_cannot_replace_its_state() {
        for existed in [false, true] {
            let transport = Arc::new(SimulatedTransport::default());
            let engine = Engine::new(Arc::new(MemoryStore::default()), transport.clone());
            let repository = engine.repository();
            let scope = Scope::private(BotId(1), UserId(2));
            let cancel = CancellationToken::new();
            if existed {
                engine
                    .transition(&scope, Transition::default(), None, &cancel)
                    .await
                    .unwrap();
            }
            let stale = repository.load_snapshot(&scope).await.unwrap();
            let duplicate = repository.load_snapshot(&scope).await.unwrap();
            let id = EventId("applied-once".into());
            let proposal = |text, event_id| {
                Transition {
                    event_id,
                    ..Transition::update_current(Screen::text("message", text))
                }
                .with_data("value", text)
                .unwrap()
            };
            let original = engine
                .transition(
                    &scope,
                    proposal("committed", Some(id.clone())),
                    None,
                    &cancel,
                )
                .await
                .unwrap();
            assert!(
                duplicate.state().applied_events.is_empty() && duplicate.state().desired.is_none()
            );

            assert!(matches!(
                engine
                    .transition_from(stale, proposal("stale", None), None, &cancel)
                    .await,
                Err(EngineError::Store(StoreError::Conflict))
            ));
            let replay = engine
                .transition_from_before(
                    duplicate,
                    proposal("must not replace", Some(id)),
                    None,
                    Some(Instant::now()),
                    &cancel,
                )
                .await
                .unwrap();
            assert_eq!(replay, original);
            assert_eq!(transport.call_count().unwrap(), 1);
            assert_eq!(repository.load(&scope).await.unwrap().1, original);
        }
    }
}
