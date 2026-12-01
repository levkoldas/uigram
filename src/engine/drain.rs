use std::{
    future::poll_fn,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::Poll,
};

use super::{edit_wave, *};

#[derive(Clone, Copy)]
pub(super) enum DrainAdmission {
    Wait,
    Defer,
    CampaignRecipient,
    Stream(crate::inbox::EventFence),
}

impl DrainAdmission {
    pub(super) fn defer_if(defer: bool) -> Self {
        if defer { Self::Defer } else { Self::Wait }
    }
}

pub(super) enum DrainMode {
    /// Finish prior work before the caller can propose another intent.
    Settle {
        admission: DrainAdmission,
        replace_unrebuildable: bool,
    },
    /// Recover a journal that has not been preflighted by this invocation.
    Recover(DrainAdmission),
    /// The new intent's exact plan was preflighted before the intent CAS.
    Prepared(DrainAdmission),
}

#[derive(Default)]
pub(super) struct Drained {
    pub(super) network: bool,
    /// The old screen is no longer rebuildable and no issued work remains.
    pub(super) blocked_reconciliation: bool,
    pub(super) finish: Option<Finish>,
}

pub(super) struct TerminalDispatch {
    count: usize,
    receipt: Option<crate::receipt::SendReceipt>,
}

impl TerminalDispatch {
    fn new(count: usize, receipt: Option<crate::receipt::SendReceipt>) -> Self {
        Self { count, receipt }
    }

    pub(super) async fn commit(
        &self,
        engine: &Engine,
        scope: &Scope,
        authority: (LeaseToken, u64),
        marked: &State,
    ) -> Result<StateRow, StoreError> {
        engine
            .commit_dispatch(scope, authority, marked, true, |state| {
                validate_send_confirmation(scope, state, self.receipt.as_ref())?;
                let mut observations = ObservedCursor::default();
                let mut receipt = self.receipt.clone();
                for _ in 0..self.count {
                    let operation = state.pending.pop_front().expect("matched terminal journal");
                    apply_confirmed(
                        state,
                        &mut observations,
                        operation.planned.action,
                        receipt.take(),
                    );
                }
                edit_wave::settle(state, self.count, false)
            })
            .await
    }
}

fn same_dispatch_plan(current: &State, marked: &State) -> bool {
    current.generation == marked.generation
        && current.edit_wave == marked.edit_wave
        && current.pending == marked.pending
        && current.observed == marked.observed
        && current.desired == marked.desired
        && current.inline_initialization == marked.inline_initialization
        && current.needs_reconcile == marked.needs_reconcile
        && current.campaign_delivery == marked.campaign_delivery
}

fn validate_send_confirmation(
    scope: &Scope,
    state: &State,
    receipt: Option<&crate::receipt::SendReceipt>,
) -> Result<(), StoreError> {
    if let Some(receipt) = receipt {
        let Action::Send { message } = &state.pending[0].planned.action else {
            unreachable!("a send receipt belongs to a send")
        };
        if !valid_delivery_remote(scope, state, message, &receipt.remote) {
            return Err(StoreError::Conflict);
        }
    }
    Ok(())
}

type Outcome = Result<Option<crate::receipt::SendReceipt>, TransportError>;

#[derive(Clone)]
enum Success {
    Confirmed(Option<crate::receipt::SendReceipt>),
    Missing,
}

struct WaveFailure {
    error: TransportError,
    retry: bool,
}

enum WaveReply {
    Confirmed,
    Missing,
    Rejected {
        error: TransportError,
        retry_at: Option<Deadline>,
        cooldown: Option<Deadline>,
    },
}

impl WaveReply {
    fn observe(engine: &Engine, bot: BotId, action: &Action, outcome: Outcome) -> Self {
        match classify(action, outcome) {
            Ok(Success::Confirmed(None)) => Self::Confirmed,
            Ok(Success::Confirmed(Some(_))) => unreachable!("edit wave cannot send messages"),
            Ok(Success::Missing) => Self::Missing,
            Err(error) => {
                let (retry_at, cooldown) = retry_schedule(engine, bot, &error, 1);
                Self::Rejected {
                    error,
                    retry_at,
                    cooldown,
                }
            }
        }
    }
}

#[derive(Default)]
struct WaveSettlement {
    replies: [Option<WaveReply>; edit_wave::WIDTH],
}

impl WaveSettlement {
    fn cooldown(&self) -> Option<Deadline> {
        self.replies
            .iter()
            .filter_map(|reply| match reply {
                Some(WaveReply::Rejected { cooldown, .. }) => *cooldown,
                _ => None,
            })
            .max()
    }

    fn apply(
        &self,
        state: &mut State,
        observations: &mut ObservedCursor,
        issued: usize,
    ) -> Result<(), StoreError> {
        if let Some(until) = self.cooldown() {
            state.cooldown_until = state.cooldown_until.max(until);
        }
        let mut missing = false;
        let mut kept = 0;
        for reply in self.replies.iter().take(issued) {
            let success = match reply {
                None => {
                    kept += 1;
                    continue;
                }
                Some(WaveReply::Rejected {
                    error, retry_at, ..
                }) => {
                    record_rejection(&mut state.pending[kept], error, *retry_at, false);
                    kept += 1;
                    continue;
                }
                Some(WaveReply::Confirmed) => Success::Confirmed(None),
                Some(WaveReply::Missing) => Success::Missing,
            };
            let operation = state.pending.remove(kept).expect("dispatched wave member");
            missing |= apply_success(state, observations, operation.planned.action, success);
        }
        edit_wave::settle(state, issued - kept, missing)
    }

    fn all_confirmed(&self, count: usize) -> bool {
        self.replies[..count]
            .iter()
            .all(|reply| matches!(reply, Some(WaveReply::Confirmed)))
    }

    fn into_failures(self) -> [Option<WaveFailure>; edit_wave::WIDTH] {
        self.replies.map(|reply| match reply {
            Some(WaveReply::Rejected {
                error, retry_at, ..
            }) => Some(WaveFailure {
                error,
                retry: retry_at.is_some(),
            }),
            _ => None,
        })
    }
}

enum Preflight {
    Needed,
    WaveOnly,
    Ready,
}

#[derive(Clone, Copy)]
struct JournalObservation<'a> {
    remote: Option<&'a RemoteMessage>,
    message: &'a Message,
    adopted: Option<&'a crate::adoption::Provenance>,
}

#[derive(Clone, Copy, Default)]
struct JournalSlot<'a> {
    current: Option<JournalObservation<'a>>,
    // Deletion does not authorize replacing a live location under the
    // same key in this plan.
    live_key: bool,
}

impl<'a> From<&'a ObservedMessage> for JournalSlot<'a> {
    fn from(old: &'a ObservedMessage) -> Self {
        Self {
            current: Some(JournalObservation {
                remote: Some(&old.remote),
                message: &old.message,
                adopted: old.adopted.as_ref(),
            }),
            live_key: crate::location::is_live(&old.message.content),
        }
    }
}

fn action_key(action: ActionRef<'_>) -> &str {
    match action {
        ActionRef::Edit { message, .. }
        | ActionRef::Send { message }
        | ActionRef::Adopt { message, .. } => &message.key,
        ActionRef::Delete { key, .. } => key,
    }
}

/// Validate the evidence shared by dispatch and explicit delivery resolution.
pub(crate) fn validate_journal_operations(state: &State) -> Result<(), StoreError> {
    if state.pending.is_empty() {
        return Ok(());
    }
    if state.needs_reconcile {
        return Err(StoreError::Corrupt(
            "render reconciliation cannot replace an unsettled journal".into(),
        ));
    }
    let issued = match state.edit_wave {
        EditWave::Idle => 1,
        EditWave::Active { remaining, .. } => remaining,
    };
    let mut inline = [Uuid::nil(); 16];
    let mut overflow;
    let ids = if let Some(ids) = inline.get_mut(..state.pending.len()) {
        ids
    } else {
        overflow = vec![Uuid::nil(); state.pending.len()];
        &mut overflow
    };
    for (index, (id, operation)) in ids.iter_mut().zip(&state.pending).enumerate() {
        if operation.id.0.is_nil() || operation.generation != state.generation {
            return Err(StoreError::Corrupt(
                "pending render operation has invalid identity or generation".into(),
            ));
        }
        let invalid_dispatch = if operation.attempts == 0 {
            operation.delivery != DeliveryState::Ready
                || operation.last_error.is_some()
                || operation.not_before_ms != Deadline::default()
        } else {
            index >= issued || matches!(operation.planned.action, Action::Adopt { .. })
        };
        if invalid_dispatch {
            return Err(StoreError::Corrupt(
                "pending render operation has invalid dispatch evidence".into(),
            ));
        }
        *id = operation.id.0;
    }
    ids.sort_unstable();
    if ids.windows(2).any(|ids| ids[0] == ids[1]) {
        return Err(StoreError::Corrupt(
            "duplicate pending render operation identity".into(),
        ));
    }
    Ok(())
}

pub(super) fn remote_matches_target(
    scope: &Scope,
    message: &Message,
    remote: &RemoteMessage,
) -> bool {
    remote.valid_identity()
        && match (&scope.target, remote, &message.options.ephemeral) {
            (Target::Chat { .. }, RemoteMessage::Chat(_), None) => true,
            (Target::Inline { id }, RemoteMessage::Inline(remote), None) => id == remote,
            (Target::Chat { .. }, RemoteMessage::Ephemeral { receiver, .. }, Some(options)) => {
                options.receiver == *receiver && scope.owner.is_none_or(|owner| owner == *receiver)
            }
            _ => false,
        }
}

/// Validate the entire recoverable prefix before dispatch. A planned send
/// reserves its key, but does not yet have a remote another action can use.
pub(super) fn validate_recovered_plan(
    scope: &Scope,
    state: &State,
    actions: ActionBatch<'_>,
) -> Result<(), StoreError> {
    crate::adoption::validate_sends(state, actions)
        .map_err(|error| StoreError::Corrupt(error.to_string()))?;
    if state.inline_initialization.is_some() {
        // The engine separately validates the one full edit that establishes
        // an inline observation without a previous snapshot.
        return Ok(());
    }
    if actions.len() <= edit_wave::WIDTH {
        // Short journals (including recovering waves) need no index of the
        // whole viewport. Use the latest projection for a repeated key, even
        // when that projection records a deletion.
        let mut projected = [("", JournalSlot::default()); edit_wave::WIDTH];
        for (index, action) in actions.iter().enumerate() {
            let key = action_key(action);
            let mut slot = projected[..index]
                .iter()
                .rev()
                .find_map(|&(earlier, old)| (earlier == key).then_some(old))
                .unwrap_or_else(|| {
                    state
                        .observed
                        .iter()
                        .find(|old| old.message.key == key)
                        .map_or_else(JournalSlot::default, JournalSlot::from)
                });
            project_action(scope, &mut slot, action)?;
            projected[index] = (key, slot);
        }
        return Ok(());
    }
    let mut projected: Vec<_> = state
        .observed
        .iter()
        .map(|old| (old.message.key.as_str(), JournalSlot::from(old)))
        .collect();
    projected.extend(actions.iter().filter_map(|action| match action {
        ActionRef::Send { message } => Some((message.key.as_str(), JournalSlot::default())),
        _ => None,
    }));
    if !projected.is_sorted_by(|a, b| a.0 < b.0) {
        // Start with the actual observation when a send will reuse its key.
        projected.sort_unstable_by_key(|(key, slot)| (*key, slot.current.is_none()));
        projected.dedup_by_key(|(key, _)| *key);
    }
    for action in actions.iter() {
        let index = projected
            .binary_search_by_key(&action_key(action), |(key, _)| *key)
            .map_err(|_| StoreError::Corrupt("pending render action has no observation".into()))?;
        project_action(scope, &mut projected[index].1, action)?;
    }
    Ok(())
}

fn project_action<'a>(
    scope: &Scope,
    slot: &mut JournalSlot<'a>,
    action: ActionRef<'a>,
) -> Result<(), StoreError> {
    let corrupt = |reason: &str| StoreError::Corrupt(reason.into());
    if action
        .message()
        .is_some_and(|message| message.validate().is_err())
    {
        return Err(corrupt("pending render action contains an invalid message"));
    }
    let remote = match action {
        ActionRef::Send { message } => {
            if !matches!(scope.target, Target::Chat { .. })
                || message.options.ephemeral.as_ref().is_some_and(|options| {
                    options.receiver.0 <= 0
                        || scope.owner.is_some_and(|owner| owner != options.receiver)
                })
            {
                return Err(corrupt("pending send does not match its target"));
            }
            if slot.current.is_some() {
                return Err(corrupt("pending send key is already observed or journaled"));
            }
            crate::location::validate_new_send(&message.content, slot.live_key)
                .map_err(|error| StoreError::Corrupt(error.to_string()))?;
            slot.current = Some(JournalObservation {
                remote: None,
                message,
                adopted: None,
            });
            return Ok(());
        }
        ActionRef::Edit { remote, .. }
        | ActionRef::Adopt { remote, .. }
        | ActionRef::Delete { remote, .. } => remote,
    };
    let Some(mut old) = slot.current.filter(|old| old.remote == Some(remote)) else {
        return Err(corrupt(
            "pending render action does not match an observation",
        ));
    };
    if !remote_matches_target(scope, old.message, remote)
        || (matches!(scope.target, Target::Inline { .. })
            && matches!(action, ActionRef::Delete { .. }))
    {
        return Err(corrupt("pending render action does not match its target"));
    }
    match action {
        ActionRef::Delete { .. } => {
            if old.message.retention != Retention::Managed {
                return Err(corrupt(
                    "pending delete would remove a retained observation",
                ));
            }
            slot.current = None;
            return Ok(());
        }
        ActionRef::Adopt { message, .. } => {
            if !old.message.same_wire_content(message)
                || (old.message.retention == Retention::Immutable
                    && message.retention != Retention::Immutable)
            {
                return Err(corrupt(
                    "pending adoption would change remote content or immutable retention",
                ));
            }
            old.message = message;
        }
        ActionRef::Edit { message, kind, .. } => {
            let current = old.message;
            if let Some(provenance) = old.adopted {
                provenance
                    .edit(current, message)
                    .map_err(|error| StoreError::Corrupt(error.to_string()))?;
            }
            if current.retention == Retention::Immutable
                || (old.adopted.is_none()
                    && (current.options != message.options
                        || !current.keyboard.editable_to(&message.keyboard)))
                || !edit_applies(kind, current, message)
            {
                return Err(corrupt(
                    "pending edit would replace an observation or change unsupported content",
                ));
            }
            old.message = message;
        }
        ActionRef::Send { .. } => unreachable!("handled before matching a remote"),
    }
    slot.current = Some(old);
    Ok(())
}

fn edit_applies(kind: EditKind, current: &Message, next: &Message) -> bool {
    // Settlement installs the whole snapshot. The request must be able to
    // apply every changed field, not just preserve the content family.
    if matches!(current.content, Content::Widget(_)) || matches!(next.content, Content::Widget(_)) {
        let (Content::Widget(old), Content::Widget(new)) = (&current.content, &next.content) else {
            return false;
        };
        if !old.same_definition(new) {
            return false;
        }
        let same_caption = || old.caption_above == new.caption_above && old.caption == new.caption;
        return match kind {
            EditKind::Caption => old.edit_data() == new.edit_data() && !same_caption(),
            EditKind::Keyboard => {
                old.edit_data() == new.edit_data()
                    && same_caption()
                    && current.keyboard != next.keyboard
            }
            kind if crate::widget::is_state_edit(kind) => {
                current.keyboard == next.keyboard
                    && same_caption()
                    && new.state_patch(kind).is_ok_and(|(public, chat)| {
                        let (old_public, old_chat) = old.edit_data();
                        let (new_public, new_chat) = new.edit_data();
                        public.is_some() == (old_public != new_public)
                            && chat.is_some() == (old_chat != new_chat)
                    })
            }
            _ => false,
        };
    }
    match classify_content(&current.content, &next.content) {
        ContentDelta::Unchanged | ContentDelta::LocalOnly => {
            kind == EditKind::Keyboard && current.keyboard != next.keyboard
        }
        ContentDelta::Edit(expected) => kind == expected,
        ContentDelta::Replace => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulation::{CallKind, Fault, SimulatedTransport};
    use std::{collections::BTreeMap, sync::Mutex};
    use tokio::sync::Notify;

    #[derive(Default)]
    struct GatedTransport {
        simulation: SimulatedTransport,
        hold_send_reply: AtomicBool,
        held_edits: Mutex<BTreeMap<&'static str, Arc<ReplyGate>>>,
        interrupt_edit: Mutex<Option<EditInterruption>>,
        awaiting_reply: Notify,
        reply: Notify,
    }

    #[derive(Default)]
    struct ReplyGate {
        waiting: Notify,
        resume: Notify,
    }

    enum EditInterruption {
        ExpireLease,
        Cancel(CancellationToken),
    }

    #[async_trait::async_trait]
    impl Transport for GatedTransport {
        fn capabilities(&self) -> Capabilities {
            self.simulation.capabilities()
        }

        fn validate(&self, scope: &Scope, actions: ActionBatch<'_>) -> Result<(), TransportError> {
            self.simulation.validate(scope, actions)
        }

        async fn send(
            &self,
            scope: &Scope,
            operation: OperationId,
            message: &Message,
        ) -> Result<RemoteMessage, TransportError> {
            let result = self.simulation.send(scope, operation, message).await;
            if self.hold_send_reply.swap(false, Ordering::Relaxed) {
                self.awaiting_reply.notify_one();
                self.reply.notified().await;
            }
            result
        }

        async fn edit(
            &self,
            scope: &Scope,
            remote: &RemoteMessage,
            message: &Message,
            kind: EditKind,
        ) -> Result<(), TransportError> {
            let interruption = self.interrupt_edit.lock().unwrap().take();
            let interrupted = interruption.is_some();
            if let Some(interruption) = interruption {
                // Cut off the rest of the wave after this adapter's first poll.
                match interruption {
                    EditInterruption::ExpireLease => {
                        tokio::time::advance(Duration::from_millis(110)).await;
                    }
                    EditInterruption::Cancel(cancel) => cancel.cancel(),
                }
            }
            let gate = self.held_edits.lock().unwrap().remove(message.key.as_str());
            if let Some(gate) = gate {
                gate.waiting.notify_one();
                gate.resume.notified().await;
            }
            if interrupted {
                self.awaiting_reply.notify_one();
                self.reply.notified().await;
            }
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
    async fn dispatch_first_poll_cannot_start_at_the_lease_deadline() {
        let scope = Scope::private(BotId(1), UserId(1));
        let transport = Arc::new(SimulatedTransport::new(false));
        let engine = Engine::new(Arc::new(MemoryStore::default()), transport.clone());
        let screen = Screen::text("test", "content");
        let state = State::default();
        let plan = engine
            .plan_screen(&scope, &state, Some(&screen), ScreenCheck::Validate)
            .unwrap();
        let operation = journal(plan, 1).pop_front().unwrap();
        let cancel = CancellationToken::new();
        let mut polled = false;
        let expires = Instant::now() + Duration::from_secs(1);
        tokio::time::advance(Duration::from_secs(1)).await;
        let result = engine
            .dispatch_operation(&scope, &state, &operation, (expires, &cancel), &mut polled)
            .await;
        assert!(matches!(
            result,
            Err(EngineError::Store(StoreError::LeaseLost))
        ));
        assert!(!polled);
        assert_eq!(transport.call_count().unwrap(), 0);
        let renewed = Instant::now() + Duration::from_secs(1);
        assert!(
            engine
                .dispatch_operation(&scope, &state, &operation, (renewed, &cancel), &mut polled)
                .await
                .unwrap()
                .unwrap()
                .is_some()
        );
        assert_eq!(transport.call_count().unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_render_settles_a_started_send_without_starting_the_tail() {
        for (count, reply) in [(1, true), (2, true), (2, false)] {
            let scope = Scope::private(BotId(1), UserId(1));
            let store = Arc::new(MemoryStore::default());
            let transport = Arc::new(GatedTransport {
                simulation: SimulatedTransport::new(false),
                hold_send_reply: AtomicBool::new(true),
                ..Default::default()
            });
            let timeout = Duration::from_millis(100);
            let engine = Engine::new(store.clone(), transport.clone())
                .configured(EngineConfig {
                    request_timeout: timeout,
                    lease_duration: Duration::from_secs(1),
                    ..Default::default()
                })
                .unwrap();
            let desired = Screen::new(
                "cancel",
                ["a", "b"]
                    .into_iter()
                    .take(count)
                    .map(|key| Message::text(key, key)),
            );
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
                _ = transport.awaiting_reply.notified() => {},
                result = &mut render => panic!("expected a dispatch awaiting its reply: {result:?}"),
            }
            let delivered = transport.simulation.messages(&scope).unwrap();
            assert_eq!(delivered.len(), 1);
            assert_eq!(delivered[0].message, desired.messages[0]);
            cancel.cancel();
            let cancelled_at = Instant::now();
            if reply {
                transport.reply.notify_one();
            } else {
                // Intentionally leave the adapter waiting. Cleanup has the
                // original request deadline, not an unlimited grace period.
                tokio::time::advance(timeout).await;
            }
            let result = tokio::time::timeout(timeout, render)
                .await
                .unwrap()
                .unwrap();
            let saved = store.load_state(&scope).await.unwrap().unwrap();
            assert!(saved.control.lease.is_none());
            assert_eq!(transport.simulation.call_count().unwrap(), 1);
            let recovery = CancellationToken::new();
            if reply {
                assert!(cancelled_at.elapsed() < timeout);
                assert_eq!(saved.state.observed[0].remote, delivered[0].remote);
                if count == 1 {
                    assert_eq!(result.unwrap(), saved.state);
                    assert!(saved.state.pending.is_empty());
                } else {
                    assert!(matches!(result, Err(EngineError::Cancelled)));
                    assert_eq!(saved.state.pending.len(), 1);
                    assert_eq!(saved.state.pending[0].attempts, 0);
                    assert_eq!(saved.state.pending[0].delivery, DeliveryState::Ready);
                }
                let recovered = engine.recover(&scope, &recovery).await.unwrap();
                assert!(
                    recovered
                        .observed
                        .iter()
                        .map(|item| &item.message)
                        .eq(desired.messages.iter())
                );
                assert_eq!(transport.simulation.call_count().unwrap(), count);
            } else {
                assert!(matches!(result, Err(EngineError::Cancelled)));
                assert!(saved.state.observed.is_empty());
                assert_eq!(saved.state.pending[0].delivery, DeliveryState::Uncertain);
                assert!(matches!(
                    engine.recover(&scope, &recovery).await,
                    Err(EngineError::Ambiguous(id)) if id == saved.state.pending[0].id
                ));
                assert_eq!(transport.simulation.call_count().unwrap(), 1);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn edit_wave_publishes_each_new_deadline_while_other_replies_are_pending() {
        let scope = Scope::private(BotId(1), UserId(1));
        let store = Arc::new(MemoryStore::default());
        let transport = Arc::new(GatedTransport::default());
        let engine = Engine::new(store.clone(), transport.clone());
        let observer = RateController::persistent(store.clone());
        let cancel = CancellationToken::new();
        let screen =
            |text| Screen::new("wave", ["a", "b", "c"].map(|key| Message::text(key, text)));
        engine
            .transition(
                &scope,
                Transition::update_current(screen("old")),
                None,
                &cancel,
            )
            .await
            .unwrap();
        let inject_wait = |deadline| {
            transport
                .simulation
                .inject(Fault {
                    kind: CallKind::Edit,
                    after_apply: false,
                    error: TransportError::FloodWait(crate::rate::Deadline::from_millis(
                        u128::from(deadline),
                    )),
                })
                .unwrap();
        };
        let first = engine.clock.deadline_after(Duration::from_secs(1));
        inject_wait(first);
        let second_reply = Arc::new(ReplyGate::default());
        let last_reply = Arc::new(ReplyGate::default());
        transport
            .held_edits
            .lock()
            .unwrap()
            .extend([("b", second_reply.clone()), ("c", last_reply.clone())]);
        let mut render = Box::pin(engine.transition(
            &scope,
            Transition::update_current(screen("new")),
            None,
            &cancel,
        ));
        tokio::select! {
            _ = last_reply.waiting.notified() => {},
            result = &mut render => panic!("wave did not wait for its last reply: {result:?}"),
        }
        let live = CancellationToken::new();
        let shared = || {
            observer.admission_deadline(
                scope.bot,
                &live,
                Some(Instant::now() + Duration::from_secs(1)),
            )
        };
        let first_shared = shared()
            .await
            .unwrap()
            .expect("first wait is visible to another worker");
        assert_eq!(first_shared.as_millis(), u128::from(first));
        tokio::time::advance(Duration::from_millis(400)).await;
        let second = engine.clock.deadline_after(Duration::from_millis(700));
        inject_wait(second);
        // Model time spent in the adapter publishing its cooldown before it
        // returns the rejection. The engine must not restart the wait.
        tokio::time::advance(Duration::from_millis(150)).await;
        cancel.cancel();
        second_reply.resume.notify_one();
        assert!(poll_fn(|cx| Poll::Ready(render.as_mut().poll(cx).is_pending())).await);
        let extended = shared()
            .await
            .unwrap()
            .expect("extension is visible before the last reply");
        assert_eq!(extended.as_millis(), first_shared.as_millis() + 100);
        assert_eq!(transport.simulation.call_count().unwrap(), 5);
        last_reply.resume.notify_one();
        assert!(matches!(render.await, Err(EngineError::Cancelled)));

        let saved = store.load_state(&scope).await.unwrap().unwrap();
        assert!(
            saved
                .state
                .pending
                .iter()
                .map(|op| op.not_before_ms.as_millis())
                .eq([first, second].map(u128::from))
        );
        assert_eq!(saved.state.cooldown_until, extended);
        assert_eq!(saved.state.observed[2].message, screen("new").messages[2]);
        let recovered = engine.recover(&scope, &live).await.unwrap();
        assert!(recovered.pending.is_empty());
        assert_eq!(transport.simulation.call_count().unwrap(), 8);
    }

    #[tokio::test]
    async fn local_quota_deadline_beyond_u64_survives_render_recovery() {
        async fn check(store: Arc<dyn Store>) {
            let scope = Scope::private(BotId(1), UserId(1));
            let transport = Arc::new(SimulatedTransport::default());
            let retry_at = Deadline::from_millis(u128::from(u64::MAX) + 317);
            transport
                .inject(Fault {
                    kind: CallKind::Send,
                    after_apply: false,
                    error: TransportError::QuotaWait(retry_at),
                })
                .unwrap();
            let engine = Engine::new(store.clone(), transport.clone())
                .configured(EngineConfig {
                    max_attempts: 1,
                    ..Default::default()
                })
                .unwrap();
            let cancel = CancellationToken::new();
            let rejected = engine
                .transition(
                    &scope,
                    Transition::managed(Screen::text("quota", "wait")),
                    None,
                    &cancel,
                )
                .await
                .unwrap_err();
            assert_eq!(rejected.retry_schedule(), Some(RetrySchedule::At(retry_at)));
            let stored = store.load(&scope).await.unwrap().unwrap();
            let report =
                crate::diagnostics::inspect_record(&stored, engine.clock.now(), 1).unwrap();
            assert_eq!(report.pending[0].not_before_ms, Some(retry_at));
            assert_eq!(stored.state.cooldown_until, Deadline::default());
            assert!(
                engine
                    .rate
                    .admission_deadline(scope.bot, &cancel, None)
                    .await
                    .unwrap()
                    .is_none()
            );
            let mut claimed = engine
                .repository()
                .claim_with_state(&scope, Uuid::new_v4(), Duration::from_secs(10))
                .await
                .unwrap();
            let result = engine
                .drain(
                    &scope,
                    claimed.token,
                    &mut claimed.revision,
                    &mut claimed.state,
                    DrainMode::Recover(DrainAdmission::Defer),
                    &cancel,
                )
                .await;
            assert!(matches!(result, Err(EngineError::Deferred(at)) if at == retry_at));
            assert_eq!(transport.call_count().unwrap(), 1);
        }

        check(Arc::new(MemoryStore::default())).await;
        #[cfg(feature = "redb")]
        {
            let directory = tempfile::tempdir().unwrap();
            let store = crate::store::RedbStore::open(directory.path().join("quota")).unwrap();
            check(Arc::new(store)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn interrupted_edit_wave_settles_issued_replies_without_resending_confirmed_edits() {
        for (flooded, superseded, cancelled) in [
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (true, true, false),
            (false, false, true),
            (true, false, true),
        ] {
            let scope = Scope::private(BotId(1), UserId(1));
            let store = Arc::new(MemoryStore::default());
            let transport = Arc::new(GatedTransport::default());
            let engine = Engine::new(store.clone(), transport.clone())
                .with_rate_controller(Arc::new(RateController::persistent(store.clone())));
            let cancel = CancellationToken::new();
            let screen =
                |text| Screen::new("wave", ["a", "b", "c"].map(|key| Message::text(key, text)));
            let before = screen("old");
            let after = screen("new");
            engine
                .transition(
                    &scope,
                    Transition::update_current(before.clone()),
                    None,
                    &cancel,
                )
                .await
                .unwrap();
            let repo = engine.repository();
            // Drive the journal directly so no heartbeat renews the lease
            // during the controlled expiry.
            let claimed = repo
                .claim_with_state(&scope, Uuid::new_v4(), Duration::from_millis(100))
                .await
                .unwrap();
            let token = claimed.token;
            let mut state = claimed.state;
            let plan = engine
                .plan_screen(&scope, &state, Some(&after), ScreenCheck::Validate)
                .unwrap();
            state.pending = journal(plan, state.generation);
            state.desired = Some(after.clone());
            let (mut revision, mut state) = repo
                .save(&scope, token, claimed.revision, state)
                .await
                .unwrap();
            if flooded {
                transport
                    .simulation
                    .inject(Fault {
                        kind: CallKind::Edit,
                        after_apply: false,
                        error: TransportError::FloodWait(crate::rate::Deadline::after(
                            Duration::from_secs(1),
                        )),
                    })
                    .unwrap();
            }
            *transport.interrupt_edit.lock().unwrap() = Some(if cancelled {
                EditInterruption::Cancel(cancel.clone())
            } else {
                EditInterruption::ExpireLease
            });
            {
                let drain = engine.drain(
                    &scope,
                    token,
                    &mut revision,
                    &mut state,
                    DrainMode::Prepared(DrainAdmission::Wait),
                    &cancel,
                );
                tokio::pin!(drain);
                tokio::select! {
                    _ = transport.awaiting_reply.notified() => {},
                    result = &mut drain => panic!("wave abandoned its issued request: {:?}", result.err()),
                }
                let mut current = store.load_state(&scope).await.unwrap().unwrap();
                let expected = current.control;
                assert_eq!(
                    current.state.edit_wave,
                    EditWave::Active {
                        remaining: 3,
                        missing: false
                    }
                );
                current.control.version += 1;
                current
                    .state
                    .data
                    .insert("concurrent".into(), serde_json::Value::Bool(true));
                assert!(
                    store
                        .compare_exchange_state(&scope, expected, &current, None, None)
                        .await
                        .unwrap()
                );
                if superseded {
                    repo.claim(&scope, Uuid::new_v4(), Duration::from_secs(5))
                        .await
                        .unwrap();
                }
                transport.reply.notify_one();
                assert!(matches!(
                    (cancelled, drain.await),
                    (true, Err(EngineError::Cancelled))
                        | (false, Err(EngineError::Store(StoreError::LeaseLost)))
                ));
            }

            assert_eq!(transport.simulation.call_count().unwrap(), 4);
            let observer = RateController::persistent(store.clone());
            let recovery = CancellationToken::new();
            let remaining = observer
                .admission_delay(scope.bot, &recovery, None)
                .await
                .unwrap();
            assert_eq!(remaining.is_zero(), !flooded);
            let saved = store.load_state(&scope).await.unwrap().unwrap();
            assert_eq!(
                saved.state.data["concurrent"],
                serde_json::Value::Bool(true)
            );
            if superseded {
                assert_ne!(saved.control.lease.unwrap().token, token);
                assert_eq!(saved.state.pending.len(), 3);
                assert_eq!(saved.state.pending[0].delivery, DeliveryState::InFlight);
                assert_eq!(saved.state.observed[0].message, before.messages[0]);
                continue;
            }
            assert_eq!(saved.control.lease.unwrap().token, token);
            assert!(
                saved
                    .state
                    .pending
                    .iter()
                    .rev()
                    .take(2)
                    .all(|op| { op.delivery == DeliveryState::Ready && op.attempts == 0 })
            );
            if flooded {
                assert_eq!(
                    saved.state.edit_wave,
                    EditWave::Active {
                        remaining: 1,
                        missing: false
                    }
                );
                assert_eq!(saved.state.pending.len(), 3);
                assert_eq!(saved.state.pending[0].delivery, DeliveryState::Ready);
                assert_eq!(saved.state.pending[0].attempts, 1);
                assert!(saved.state.cooldown_until.as_millis() > u128::from(engine.clock.now()));
                assert_eq!(saved.state.observed[0].message, before.messages[0]);
            } else {
                assert_eq!(saved.state.edit_wave, EditWave::Idle);
                assert_eq!(saved.state.pending.len(), 2);
                assert_eq!(saved.state.observed[0].message, after.messages[0]);
            }
            if cancelled {
                repo.release(&scope, token).await.unwrap();
            }
            let recovered = engine.recover(&scope, &recovery).await.unwrap();
            assert!(recovered.pending.is_empty());
            assert!(
                recovered
                    .observed
                    .iter()
                    .map(|msg| &msg.message)
                    .eq(after.messages.iter())
            );
            assert_eq!(
                transport.simulation.call_count().unwrap(),
                6 + usize::from(flooded)
            );
        }
    }
}

#[derive(Clone, Copy)]
struct DispatchMark {
    delivery: DeliveryState,
    attempts: u32,
    width: usize,
}

impl DispatchMark {
    fn restore_unpolled(self, state: &mut State, issued: usize) {
        // A fresh wave starts idle and every member has the head's previous
        // delivery (Ready) and attempt count (zero).
        if self.width >= 2 {
            state.edit_wave = if issued == 0 {
                EditWave::Idle
            } else {
                EditWave::Active {
                    remaining: issued,
                    missing: false,
                }
            };
        }
        for operation in state.pending.range_mut(issued..self.width.max(1)) {
            operation.delivery = self.delivery;
            operation.attempts = self.attempts;
        }
    }
}

impl Engine {
    pub(super) async fn drain(
        &self,
        scope: &Scope,
        lease: LeaseToken,
        revision: &mut u64,
        state: &mut State,
        mode: DrainMode,
        cancel: &CancellationToken,
    ) -> Result<Drained, EngineError> {
        if cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        let allow_wave = edit_wave::eligible_target(&scope.target);
        let cooldown = state.cooldown_until;
        if cooldown.as_millis() > u128::from(self.clock.now()) {
            self.rate.restore(scope.bot, cooldown);
            // Republish a rejection journaled before an interrupted rate write.
            self.rate.publish(scope.bot, cancel).await?;
        }
        let (finish_with_release, admission, replace_unrebuildable) = match mode {
            DrainMode::Settle {
                admission,
                replace_unrebuildable,
            } => (false, admission, replace_unrebuildable),
            DrainMode::Recover(admission) | DrainMode::Prepared(admission) => {
                (true, admission, false)
            }
        };
        let defer = !matches!(admission, DrainAdmission::Wait);
        let event_fence = match admission {
            DrainAdmission::Stream(fence) => Some(fence),
            _ => None,
        };
        let mut preflight = if matches!(mode, DrainMode::Prepared(_)) {
            Preflight::Ready
        } else {
            Preflight::Needed
        };

        let mut drained = Drained::default();
        let mut attempts = 0_u32;
        let mut transient_backoff = false;
        let mut wave_failures = [const { None::<WaveFailure> }; edit_wave::WIDTH]
            .into_iter()
            .flatten();
        let mut observations = ObservedCursor::default();
        loop {
            if state.needs_reconcile {
                if cancel.is_cancelled() {
                    return Err(EngineError::Cancelled);
                }
                if !self
                    .replan(scope, state, replace_unrebuildable, cancel)
                    .await?
                {
                    // No journal or checkpoint was started for the old
                    // screen. The next intent must commit the replacement.
                    drained.blocked_reconciliation = true;
                    return Ok(drained);
                }
                observations = ObservedCursor::default();
                if state.pending.is_empty() && finish_with_release {
                    // Clearing the reconciliation marker is the terminal write.
                    break;
                }
                (*revision, *state) = self
                    .checkpoint(scope, lease, *revision, std::mem::take(state))
                    .await?;
                preflight = Preflight::Ready;
            }
            let Some(head) = state.pending.front() else {
                return Ok(drained);
            };
            if cancel.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            if attempts == 0
                && let Some(failure) = wave_failures.next()
            {
                // These failures are the leading survivors, in journal order.
                // The wave already spent one attempt from this head's budget.
                if !failure.retry || self.config.max_attempts == 1 {
                    return Err(failure.error.into());
                }
                attempts = 1;
                transient_backoff = matches!(failure.error, TransportError::Retryable(_));
            }
            let previously_ambiguous = head.delivery != DeliveryState::Ready;
            let ambiguous_send = (previously_ambiguous
                && matches!(head.planned.action, Action::Send { .. }))
            .then_some(head.id);
            if let Some(id) = ambiguous_send
                && !self.transport.capabilities().replay_safe_sends
            {
                return Err(EngineError::Ambiguous(id));
            }
            let network = !matches!(head.planned.action, Action::Adopt { .. });
            if defer {
                // Hand off persisted cooldowns, but keep the bounded retry
                // budget for transient failures observed in this drain.
                let mut retry_at = if transient_backoff {
                    Deadline::default()
                } else {
                    head.not_before_ms
                };
                if network {
                    retry_at = retry_at.max(state.cooldown_until);
                }
                if retry_at.as_millis() > u128::from(self.clock.now()) {
                    return Err(EngineError::Deferred(retry_at));
                }
            }
            transient_backoff = false;
            if match preflight {
                Preflight::Needed => true,
                Preflight::WaveOnly => state.edit_wave == EditWave::Idle,
                Preflight::Ready => false,
            } {
                // Do not let a preflight failure hide a send that is already
                // blocked on external delivery evidence.
                let actions = match state.edit_wave {
                    EditWave::Active { remaining, .. } => {
                        // Recover only attempted edits first. A missing result can
                        // invalidate the unissued tail; otherwise check it after
                        // the wave's confirmed outcomes have been checkpointed.
                        preflight = Preflight::WaveOnly;
                        ActionBatch::from_pending_prefix(&state.pending, remaining)
                    }
                    EditWave::Idle => {
                        preflight = Preflight::Ready;
                        ActionBatch::from_pending(&state.pending)
                    }
                };
                validate_recovered_plan(scope, state, actions)?;
                self.preflight(scope, actions, cancel, None)
                    .await
                    .map_err(|error| preserve_send_ambiguity(error, ambiguous_send))?;
            }

            if head.not_before_ms != Deadline::default() {
                loop {
                    let delay = head.not_before_ms.remaining(self.clock.now_nanos());
                    if delay.is_zero() {
                        break;
                    }
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(EngineError::Cancelled),
                        _ = tokio::time::sleep(delay.min(crate::time::MAX_SLEEP)) => {},
                    }
                }
            }
            let mut outcome = None;
            let mut settlement = WaveSettlement::default();
            let width;
            if network {
                if defer {
                    if let Some(retry_at) = self
                        .rate
                        .admission_deadline(scope.bot, cancel, None)
                        .await?
                    {
                        return Err(EngineError::Deferred(retry_at));
                    }
                } else {
                    self.rate.wait(scope.bot, cancel).await?;
                }
                if cancel.is_cancelled() {
                    return Err(EngineError::Cancelled);
                }
                // Timer and rate waits can make more members eligible. Build
                // the wave immediately before the durable dispatch mark.
                width =
                    if allow_wave && state.edit_wave == EditWave::Idle && state.pending.len() > 1 {
                        edit_wave::ready_prefix(state, self.clock.now(), observations)
                    } else {
                        0
                    };
                let head = &state.pending[0];
                let mark = DispatchMark {
                    delivery: head.delivery,
                    attempts: head.attempts,
                    width,
                };
                if width >= 2 {
                    for operation in state.pending.iter_mut().take(width) {
                        mark_dispatched(operation);
                    }
                    state.edit_wave = EditWave::Active {
                        remaining: width,
                        missing: false,
                    };
                } else {
                    mark_dispatched(&mut state.pending[0]);
                }
                let budget = self.storage_budget("render dispatch mark timed out")?;
                let (saved, marked, authorization) = self
                    .repository
                    .save_for_dispatch(
                        scope,
                        (lease, *revision),
                        std::mem::take(state),
                        event_fence,
                        &self.clock,
                        (budget, (cancel, || EngineError::Cancelled)),
                    )
                    .await?;
                (*revision, *state) = (saved, marked);
                let mut polled = [false; edit_wave::WIDTH];
                let result = match authorization {
                    Err(error) => Err(error),
                    Ok(expires) if width >= 2 => {
                        self.wave_outcomes(
                            scope,
                            state,
                            width,
                            (expires, cancel),
                            &mut polled,
                            &mut settlement.replies,
                        )
                        .await
                    }
                    Ok(expires) => self
                        .dispatch_operation(
                            scope,
                            state,
                            &state.pending[0],
                            (expires, cancel),
                            &mut polled[0],
                        )
                        .await
                        .map(|reply| outcome = Some(reply)),
                };
                if let Err(error) = result {
                    let issued = polled.into_iter().take_while(|&polled| polled).count();
                    let count = width.max(1);
                    let restored = issued < count;
                    let has_replies = settlement.replies.iter().any(Option::is_some);
                    if restored || has_replies {
                        let budget =
                            self.storage_budget("interrupted render settlement timed out")?;
                        let flood = settlement.cooldown().is_some();
                        let commit = self.repository.settle_dispatch(
                            scope,
                            (lease, *revision),
                            budget,
                            None,
                            |current| {
                                // Applying replies can change observations or discard a ready
                                // tail on NotFound. Never apply them to a different plan.
                                let same_plan = if has_replies {
                                    same_dispatch_plan(current, state)
                                } else {
                                    current
                                        .pending
                                        .iter()
                                        .take(count)
                                        .eq(state.pending.iter().take(count))
                                };
                                if current.generation != state.generation
                                    || current.edit_wave != state.edit_wave
                                    || !same_plan
                                {
                                    return Err(StoreError::Conflict);
                                }
                                if restored {
                                    mark.restore_unpolled(current, issued);
                                }
                                if has_replies {
                                    settlement.apply(
                                        current,
                                        &mut ObservedCursor::default(),
                                        issued,
                                    )?;
                                }
                                Ok(())
                            },
                        );
                        tokio::pin!(commit);
                        self.settle_with_cooldown(scope.bot, flood, commit).await?;
                    }
                    return Err(error);
                }
            } else {
                // Adoption has no transport effect or request deadline.
                if cancel.is_cancelled() {
                    return Err(EngineError::Cancelled);
                }
                width = 0;
                outcome = Some(Ok(None));
            }
            drained.network |= network;
            let terminal = network
                && finish_with_release
                && state.pending.len() == width.max(1)
                && !state.needs_reconcile
                && !matches!(state.edit_wave, EditWave::Active { missing: true, .. });

            if width >= 2 {
                if terminal && settlement.all_confirmed(width) {
                    drained.finish = Some(Finish::Dispatch {
                        revision: *revision,
                        confirmed: TerminalDispatch::new(width, None),
                    });
                    return Ok(drained);
                }
                let start = observations;
                let row = {
                    let commit =
                        self.commit_dispatch(scope, (lease, *revision), state, false, |current| {
                            observations = start;
                            settlement.apply(current, &mut observations, width)
                        });
                    tokio::pin!(commit);
                    self.settle_with_cooldown(scope.bot, settlement.cooldown().is_some(), commit)
                        .await?
                };
                (*revision, *state) = (row.control.state_revision, row.state);
                wave_failures = settlement.into_failures().into_iter().flatten();
            } else {
                let reply = classify(
                    &state.pending[0].planned.action,
                    outcome.expect("collected outcome"),
                );
                if terminal && let Ok(Success::Confirmed(receipt)) = reply {
                    drained.finish = Some(Finish::Dispatch {
                        revision: *revision,
                        confirmed: TerminalDispatch::new(1, receipt),
                    });
                    return Ok(drained);
                }
                match reply {
                    Ok(success) if network => {
                        let start = observations;
                        let row = self
                            .commit_dispatch(scope, (lease, *revision), state, false, |current| {
                                if let Success::Confirmed(receipt) = &success {
                                    validate_send_confirmation(scope, current, receipt.as_ref())?;
                                }
                                observations = start;
                                apply_head_success(current, &mut observations, success.clone())
                            })
                            .await?;
                        (*revision, *state) = (row.control.state_revision, row.state);
                        attempts = 0;
                    }
                    Ok(success) => {
                        apply_head_success(state, &mut observations, success)?;
                        attempts = 0;
                    }
                    Err(mut error) => {
                        attempts += 1;
                        let refused = matches!(admission, DrainAdmission::CampaignRecipient)
                            && !previously_ambiguous
                            && matches!(state.pending[0].planned.action, Action::Send { .. })
                            && matches!(error, TransportError::Forbidden(_));
                        if refused
                            && let TransportError::Forbidden(reason) = &mut error
                            && let Some((end, _)) = reason
                                .char_indices()
                                .nth(crate::broadcast::MAX_FAILURE_REASON_CHARS)
                        {
                            reason.truncate(end);
                        }
                        let (retry_at, cooldown) =
                            retry_schedule(self, scope.bot, &error, attempts);
                        let row = {
                            let commit = self.commit_dispatch(
                                scope,
                                (lease, *revision),
                                state,
                                false,
                                |current| {
                                    if refused && let TransportError::Forbidden(reason) = &error {
                                        let head = &current.pending[0];
                                        let refusal = CampaignRefusal {
                                            operation: head.id,
                                            attempts: head.attempts,
                                            partial: !current.observed.is_empty(),
                                            reason: reason.clone(),
                                        };
                                        CampaignDelivery::write_refusal(current, refusal)?;
                                    }
                                    if let Some(until) = cooldown {
                                        current.cooldown_until = current.cooldown_until.max(until);
                                    }
                                    record_rejection(
                                        &mut current.pending[0],
                                        &error,
                                        retry_at,
                                        previously_ambiguous,
                                    );
                                    Ok(())
                                },
                            );
                            tokio::pin!(commit);
                            self.settle_with_cooldown(scope.bot, cooldown.is_some(), commit)
                                .await?
                        };
                        (*revision, *state) = (row.control.state_revision, row.state);
                        if refused {
                            return Ok(drained);
                        }
                        if cancel.is_cancelled() {
                            return Err(EngineError::Cancelled);
                        }
                        if retry_at.is_none() || attempts >= self.config.max_attempts {
                            return Err(preserve_send_ambiguity(error.into(), ambiguous_send));
                        }
                        transient_backoff = matches!(error, TransportError::Retryable(_));
                        continue;
                    }
                }
            }

            if !network {
                if state.pending.is_empty() && !state.needs_reconcile && finish_with_release {
                    break;
                }
                (*revision, *state) = self
                    .checkpoint(scope, lease, *revision, std::mem::take(state))
                    .await?;
            }
        }
        drained.finish = Some(Finish::Save {
            revision: *revision,
            effects: None,
            network_free: None,
        });
        Ok(drained)
    }

    async fn settle_with_cooldown(
        &self,
        bot: BotId,
        flood: bool,
        settle: Pin<&mut (dyn Future<Output = Result<StateRow, StoreError>> + Send)>,
    ) -> Result<StateRow, EngineError> {
        if !flood {
            return Ok(settle.await?);
        }
        // A flood response affects other scopes even if this one loses its
        // lease or its journal write fails. Publish on the separate bot key
        // without waiting for the render write or observing render cancellation.
        // Join borrowed futures so this path doesn't embed a second copy
        // of the storage future in the render task.
        let cleanup = CancellationToken::new();
        let (stored, published) = tokio::join!(settle, self.rate.publish(bot, &cleanup));
        match stored {
            Ok(value) => {
                published?;
                Ok(value)
            }
            Err(error) => {
                if let Err(publication) = published {
                    tracing::warn!(%publication, "failed to publish render flood cooldown");
                }
                Err(error.into())
            }
        }
    }

    async fn commit_dispatch(
        &self,
        scope: &Scope,
        authority: (LeaseToken, u64),
        marked: &State,
        release: bool,
        mut apply: impl FnMut(&mut State) -> Result<(), StoreError>,
    ) -> Result<StateRow, StoreError> {
        let budget = self.storage_budget("dispatch settlement timed out")?;
        self.repository
            .settle_dispatch(
                scope,
                authority,
                budget,
                release.then_some(&self.clock),
                |current| {
                    if !same_dispatch_plan(current, marked) {
                        return Err(StoreError::Conflict);
                    }
                    apply(current)
                },
            )
            .await
    }

    async fn checkpoint(
        &self,
        scope: &Scope,
        lease: LeaseToken,
        revision: u64,
        state: State,
    ) -> Result<(u64, State), StoreError> {
        let budget = self.storage_budget("render checkpoint timed out")?;
        self.repository
            .save_checkpoint(scope, (lease, revision), state, &self.clock, Some(budget))
            .await
    }

    async fn replan(
        &self,
        scope: &Scope,
        state: &mut State,
        replace_unrebuildable: bool,
        cancel: &CancellationToken,
    ) -> Result<bool, EngineError> {
        if crate::adoption::desired_has_missing_import(state) {
            if replace_unrebuildable {
                return Ok(false);
            }
            return Err(crate::adoption::Error(
                "an adopted message is missing; submit a new screen without its reserved key",
            )
            .into());
        }
        if let Some(desired) = &state.desired {
            let plan = match self.plan_screen(scope, state, Some(desired), ScreenCheck::Validate) {
                Err(EngineError::Plan(
                    PlanError::RetainedWouldMove(_) | PlanError::UnsendableLocation { .. },
                )) if replace_unrebuildable => {
                    return Ok(false);
                }
                result => result?,
            };
            if !plan.actions.is_empty() {
                self.preflight(scope, plan.action_batch(), cancel, None)
                    .await?;
            }
            state.pending = journal(plan, state.generation);
        }
        state.needs_reconcile = false;
        Ok(true)
    }

    async fn dispatch_operation(
        &self,
        scope: &Scope,
        state: &State,
        operation: &PendingOperation,
        (expires, cancel): (Instant, &CancellationToken),
        polled: &mut bool,
    ) -> Result<Outcome, EngineError> {
        let deadline = self.request_deadline()?;
        let result = before_deadline(deadline, async {
            // Cancellation and the lease gate the first adapter poll, not its
            // reply. Dropping a started attempt cannot retract its effect.
            if cancel.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            if Instant::now() >= expires {
                return Err(StoreError::LeaseLost.into());
            }
            *polled = true;
            Ok(self.execute(scope, state, operation).await)
        })
        .await;
        match result {
            Some(outcome) => outcome,
            None if *polled => Ok(Err(TransportError::Uncertain(
                "request deadline elapsed".into(),
            ))),
            None if cancel.is_cancelled() => Err(EngineError::Cancelled),
            None => Err(TransportError::Retryable(
                "request deadline elapsed before dispatch".into(),
            )
            .into()),
        }
    }

    async fn wave_outcomes(
        &self,
        scope: &Scope,
        state: &State,
        width: usize,
        authorization: (Instant, &CancellationToken),
        polled: &mut [bool; edit_wave::WIDTH],
        outcomes: &mut [Option<WaveReply>; edit_wave::WIDTH],
    ) -> Result<(), EngineError> {
        let interrupted = AtomicBool::new(false);
        let shared = self.rate.has_shared_store();
        let publish_requested = AtomicBool::new(false);
        let mut operations = state.pending.iter().take(width);
        let [first, second, third, fourth]: [_; edit_wave::WIDTH] =
            std::array::from_fn(|_| operations.next());
        let [first_polled, second_polled, third_polled, fourth_polled] = polled;
        let [first_outcome, second_outcome, third_outcome, fourth_outcome] = outcomes;
        let dispatch = async |operation: Option<&PendingOperation>,
                              polled: &mut bool,
                              outcome: &mut Option<WaveReply>| {
            let Some(operation) = operation else {
                return Ok(());
            };
            // All members run in this task. Once an attempt cannot start,
            // the remaining unpolled suffix must not start either.
            if interrupted.load(Ordering::Relaxed) {
                return Ok(());
            }
            match self
                .dispatch_operation(scope, state, operation, authorization, polled)
                .await
            {
                Ok(reply) => {
                    let reply =
                        WaveReply::observe(self, scope.bot, &operation.planned.action, reply);
                    if shared
                        && matches!(
                            reply,
                            WaveReply::Rejected {
                                cooldown: Some(_),
                                ..
                            }
                        )
                    {
                        publish_requested.store(true, Ordering::Relaxed);
                    }
                    *outcome = Some(reply);
                    Ok(())
                }
                Err(error) => {
                    interrupted.store(true, Ordering::Relaxed);
                    Err(error)
                }
            }
        };
        let wave = async {
            let (first, second, third, fourth) = tokio::join!(
                // Preserve first-poll order so undispatched work is a suffix.
                biased;
                dispatch(first, first_polled, first_outcome),
                dispatch(second, second_polled, second_outcome),
                dispatch(third, third_polled, third_outcome),
                dispatch(fourth, fourth_polled, fourth_outcome),
            );
            first.and(second).and(third).and(fourth)
        };
        tokio::pin!(wave);
        let mut publication: Option<
            futures_util::future::BoxFuture<'_, Result<(), crate::rate::Error>>,
        > = None;
        poll_fn(|cx| {
            let replies = wave.as_mut().poll(cx);
            if replies.is_ready() {
                // Do not delay journaling for this early publication. An
                // unacknowledged max-write is safe to retry during settlement.
                return replies;
            }
            // Run at most one publication at a time. Extensions during that
            // write are coalesced and sampled by the next publication.
            loop {
                if publication.is_none() && publish_requested.swap(false, Ordering::Relaxed) {
                    // Keep the storage future off the render stack, only on floods.
                    publication = Some(Box::pin(async {
                        self.rate
                            .publish(scope.bot, &CancellationToken::new())
                            .await
                    }));
                }
                let Some(work) = &mut publication else { break };
                let Poll::Ready(result) = work.as_mut().poll(cx) else {
                    break;
                };
                publication = None;
                if let Err(error) = result {
                    tracing::warn!(%error, "early render flood publication failed");
                }
            }
            Poll::Pending
        })
        .await
    }
}

fn retry_schedule(
    engine: &Engine,
    bot: BotId,
    error: &TransportError,
    attempts: u32,
) -> (Option<Deadline>, Option<Deadline>) {
    match error {
        TransportError::FloodWait(deadline) => {
            engine.rate.restore(bot, *deadline);
            (Some(*deadline), Some(*deadline))
        }
        TransportError::QuotaWait(deadline) => (Some(*deadline), None),
        TransportError::Retryable(_) => {
            let delay = Duration::from_millis(100 * 2u64.pow(attempts.min(8)));
            (
                Some(Deadline::from_millis(
                    engine.clock.deadline_after_wide(delay),
                )),
                None,
            )
        }
        _ => (None, None),
    }
}

fn record_rejection(
    pending: &mut PendingOperation,
    error: &TransportError,
    retry_at: Option<Deadline>,
    previously_ambiguous: bool,
) {
    // A rejection describes this attempt, not an earlier dispatch whose
    // outcome was lost. Keep that intent ineligible for superseding.
    pending.delivery = if previously_ambiguous || matches!(error, TransportError::Uncertain(_)) {
        DeliveryState::Uncertain
    } else {
        DeliveryState::Ready
    };
    pending.last_error = Some(error.to_string());
    if let Some(retry_at) = retry_at {
        pending.not_before_ms = retry_at;
    }
}

fn preserve_send_ambiguity(error: EngineError, ambiguous_send: Option<OperationId>) -> EngineError {
    // Refusing a replay does not resolve the preceding delivery. Keep retry
    // and flood signals actionable; a new uncertain response is also retryable
    // with the same ID on transports that support safe replay.
    match (ambiguous_send, error) {
        (Some(id), EngineError::Transport(error))
            if !matches!(
                error,
                TransportError::FloodWait(_)
                    | TransportError::QuotaWait(_)
                    | TransportError::Retryable(_)
                    | TransportError::Uncertain(_)
            ) =>
        {
            EngineError::Ambiguous(id)
        }
        (_, error) => error,
    }
}

fn mark_dispatched(operation: &mut PendingOperation) {
    operation.delivery = DeliveryState::InFlight;
    operation.attempts = operation.attempts.saturating_add(1);
}

fn classify(action: &Action, outcome: Outcome) -> Result<Success, TransportError> {
    match outcome {
        Ok(remote) => Ok(Success::Confirmed(remote)),
        Err(TransportError::NotModified) if matches!(action, Action::Edit { .. }) => {
            Ok(Success::Confirmed(None))
        }
        Err(TransportError::NotFound) if matches!(action, Action::Delete { .. }) => {
            Ok(Success::Confirmed(None))
        }
        // An inline ID can address an edit, but never a replacement send.
        Err(TransportError::NotFound)
            if matches!(action, Action::Edit {
                remote: RemoteMessage::Chat(_) | RemoteMessage::Ephemeral { .. },
                message,
                ..
            } if !crate::location::is_live(&message.content) && !matches!(message.content, Content::Widget(_))) =>
        {
            Ok(Success::Missing)
        }
        Err(error) => Err(error),
    }
}

fn apply_success(
    state: &mut State,
    observations: &mut ObservedCursor,
    action: Action,
    success: Success,
) -> bool {
    match success {
        Success::Confirmed(remote) => {
            apply_confirmed(state, observations, action, remote);
            false
        }
        Success::Missing => {
            let Action::Edit { remote, .. } = action else {
                unreachable!("only missing edits replan")
            };
            observations.remove(&mut state.observed, &remote);
            true
        }
    }
}

fn apply_head_success(
    state: &mut State,
    observations: &mut ObservedCursor,
    success: Success,
) -> Result<(), StoreError> {
    let operation = state.pending.pop_front().expect("matched journal head");
    let missing = apply_success(state, observations, operation.planned.action, success);
    edit_wave::settle(state, 1, missing)
}
