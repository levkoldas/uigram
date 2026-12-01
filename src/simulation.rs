//! Deterministic in-process Telegram model for previews, replay and fault tests.
//! Models append-only message order with optional stable-ID send deduplication.

use crate::{
    callback_query::{Acknowledger, Answer, validate_answer},
    event::QueryId,
    model::*,
    plan::*,
    store::OperationId,
    text::Text,
    transport::*,
};
use async_trait::async_trait;
use std::{
    cell::LazyCell,
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Mutex, TryLockError},
};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallKind {
    Send,
    Edit,
    Delete,
}

#[derive(Debug, Clone)]
pub struct Call {
    pub scope: Scope,
    pub kind: CallKind,
    pub operation: Option<OperationId>,
}

/// One simulated callback answer attempt, separate from rendering history.
#[derive(Clone, PartialEq, Eq)]
pub struct CallbackAcknowledgement {
    pub bot: BotId,
    pub query: QueryId,
    pub toast: Option<String>,
}

impl std::fmt::Debug for CallbackAcknowledgement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallbackAcknowledgement")
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub struct Fault {
    pub kind: CallKind,
    /// Fail before accepting the request, or lose the response after a state change.
    /// Replays that return a stored receipt, no-ops and rejections do not consume
    /// a post-commit fault.
    pub after_apply: bool,
    pub error: TransportError,
}

#[derive(Default)]
struct SimState {
    messages: BTreeMap<Scope, Vec<ObservedMessage>>,
    sends: BTreeMap<uuid::Uuid, (Scope, Message, RemoteMessage)>,
    next_id: i32,
    calls: Vec<Call>,
    acknowledgements: Vec<CallbackAcknowledgement>,
    faults: VecDeque<Fault>,
}

/// An offline transport with deterministic fault injection and call recording.
/// New sends fail without delivery if the positive message ID range is
/// exhausted. Replay-safe sends can still return their existing remote ID.
pub struct SimulatedTransport {
    state: Mutex<SimState>,
    replay_safe: bool,
    call_limit: Option<usize>,
}

impl Default for SimulatedTransport {
    fn default() -> Self {
        Self::new(true)
    }
}

impl SimulatedTransport {
    pub fn new(replay_safe: bool) -> Self {
        Self {
            state: Mutex::new(SimState::default()),
            replay_safe,
            call_limit: None,
        }
    }
    /// Stop before accepting another request when the recording budget is full.
    /// Render attempts and callback acknowledgements share this budget.
    /// Existing recordings and effects remain available for diagnosis.
    pub fn bounded(replay_safe: bool, call_limit: usize) -> Result<Self, TransportError> {
        if call_limit == 0 {
            return Err(TransportError::Invalid(
                "simulation call limit must be positive".into(),
            ));
        }
        Ok(Self {
            call_limit: Some(call_limit),
            ..Self::new(replay_safe)
        })
    }

    fn check_capacity(&self, state: &SimState) -> Result<(), TransportError> {
        if self
            .call_limit
            .is_some_and(|limit| state.calls.len() + state.acknowledgements.len() >= limit)
        {
            return Err(TransportError::Invalid(
                "simulation call limit reached".into(),
            ));
        }
        Ok(())
    }
    fn record(
        &self,
        state: &mut SimState,
        scope: &Scope,
        kind: CallKind,
        operation: Option<OperationId>,
    ) -> Result<(), TransportError> {
        self.check_capacity(state)?;
        state.calls.push(Call {
            scope: scope.clone(),
            kind,
            operation,
        });
        Ok(())
    }
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, SimState>, TransportError> {
        self.state
            .lock()
            .map_err(|e| TransportError::Invalid(e.to_string()))
    }
    pub fn inject(&self, fault: Fault) -> Result<(), TransportError> {
        if fault.after_apply && !matches!(fault.error, TransportError::Uncertain(_)) {
            return Err(TransportError::Invalid(
                "post-commit faults must have uncertain outcomes".into(),
            ));
        }
        self.lock()?.faults.push_back(fault);
        Ok(())
    }
    /// Own a copy of the messages currently visible in a scope, in display order.
    pub fn messages(&self, scope: &Scope) -> Result<Vec<ObservedMessage>, TransportError> {
        self.inspect_messages(scope, <[ObservedMessage]>::to_vec)
    }

    /// Inspect the visible messages without cloning them. An unknown scope has
    /// an empty slice. The callback runs under the simulator lock: keep it short
    /// and do not call back into this simulator or wait for work that uses it.
    /// Use [`Self::messages`] for an owned snapshot.
    pub fn inspect_messages<T>(
        &self,
        scope: &Scope,
        inspect: impl FnOnce(&[ObservedMessage]) -> T,
    ) -> Result<T, TransportError> {
        let state = self.lock()?;
        let messages = state.messages.get(scope).map_or(&[][..], Vec::as_slice);
        Ok(inspect(messages))
    }

    /// Count recorded render calls, including rejected or duplicate requests that
    /// reached the simulator. Requests over the recording budget are excluded.
    pub fn call_count(&self) -> Result<usize, TransportError> {
        self.inspect_calls(<[Call]>::len)
    }

    /// Snapshot the recorded render history in dispatch order.
    pub fn calls(&self) -> Result<Vec<Call>, TransportError> {
        self.inspect_calls(<[Call]>::to_vec)
    }

    /// Inspect recorded attempts in dispatch order without cloning them.
    /// The callback runs under the simulator lock: keep it short and do not
    /// call back into this simulator or wait for work that uses it.
    /// Use [`Self::calls`] for an owned snapshot.
    pub fn inspect_calls<T>(
        &self,
        inspect: impl FnOnce(&[Call]) -> T,
    ) -> Result<T, TransportError> {
        let state = self.lock()?;
        Ok(inspect(&state.calls))
    }

    /// Inspect callback answer attempts in order. The callback runs under the
    /// simulator lock: keep it short and do not call back into this simulator
    /// or wait for work that uses it.
    pub fn inspect_acknowledgements<T>(
        &self,
        inspect: impl FnOnce(&[CallbackAcknowledgement]) -> T,
    ) -> Result<T, TransportError> {
        let state = self.lock()?;
        Ok(inspect(&state.acknowledgements))
    }

    /// Seed a confirmed delivery using its explicit display placement. Makes no
    /// send call and keeps ordinary/ephemeral identities in separate namespaces.
    pub fn seed_adoption(&self, batch: &crate::adoption::Batch) -> Result<(), TransportError> {
        let mut state = self.lock()?;
        let scope = batch.scope();
        let current = state.messages.get(scope).map_or(&[][..], Vec::as_slice);
        if batch.conflicts_with(current.iter().map(|m| (m.message.key.as_str(), &m.remote))) {
            return Err(TransportError::Invalid("duplicate seeded delivery".into()));
        }
        let index = batch
            .placement_index(current)
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        let incoming = batch.messages();
        install_seed(&mut state, scope, incoming, index)?;
        let last = incoming.last().expect("nonempty adoption batch");
        let id = match last.remote {
            RemoteMessage::Chat(id) | RemoteMessage::Ephemeral { id, .. } => id.0,
            RemoteMessage::Inline(_) => unreachable!("validated adoption batch"),
        };
        state.next_id = state.next_id.max(id);
        Ok(())
    }
    /// Seed ordinary deliveries in numeric ID order without recording a send.
    /// Empty seeds do nothing. Nonempty seeds reject scopes whose existing
    /// order cannot be inferred from ordinary IDs; use explicit placement
    /// when importing confirmed deliveries into those scopes.
    /// Seeding `i32::MAX` exhausts new IDs but preserves existing send receipts.
    pub fn seed_chat(
        &self,
        scope: &Scope,
        observed: &[ObservedMessage],
    ) -> Result<(), TransportError> {
        scope
            .validate()
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        if !matches!(scope.target, Target::Chat { .. }) {
            return Err(TransportError::Invalid("chat scope required".into()));
        }
        if observed.is_empty() {
            return Ok(());
        }
        crate::adoption::validate_observed(observed)
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        let mut keys = BTreeSet::new();
        let invalid_seed = || TransportError::Invalid("invalid or duplicate seed message".into());
        let mut ordered = true;
        let (mut first, mut last) = (i32::MAX, 0);
        let validation = observed.iter().try_for_each(|old| {
            old.message
                .validate()
                .and_then(|_| old.message.validate_context(scope))
                .map_err(|e| TransportError::Invalid(e.to_string()))?;
            let RemoteMessage::Chat(id) = old.remote else {
                return Err(TransportError::Invalid("chat remote required".into()));
            };
            if old.message.options.ephemeral.is_some()
                || id.0 <= 0
                || !keys.insert(old.message.key.as_str())
            {
                return Err(invalid_seed());
            }
            ordered &= id.0 > last;
            first = first.min(id.0);
            last = last.max(id.0);
            Ok(())
        });
        let mut state = self.lock()?;
        let current = state.messages.get(scope).map_or(&[][..], Vec::as_slice);
        // Only index the validated prefix so a conflict still takes
        // precedence over a later invalid seed. Allocate no ID index for
        // disjoint ranges or a single ID. An overlap searches compact IDs
        // rather than jumping between larger observation records.
        let prefix = &observed[..keys.len()];
        let ids = LazyCell::new(|| {
            let mut ids: Vec<_> = prefix
                .iter()
                .map(|row| match row.remote {
                    RemoteMessage::Chat(id) => id,
                    _ => unreachable!("validated seed contains only chat IDs"),
                })
                .collect();
            if !ordered {
                ids.sort_unstable();
            }
            ids
        });
        if !prefix.is_empty()
            && current.iter().any(|old| {
                keys.contains(old.message.key.as_str())
                    || matches!(old.remote, RemoteMessage::Chat(id)
                        if (first..=last).contains(&id.0)
                            && (first == last || ids.binary_search(&id).is_ok()))
            })
        {
            return Err(invalid_seed());
        }
        validation?;
        let index =
            crate::adoption::implicit_chat_index(current, MessageId(first), MessageId(last))
                .map_err(|e| TransportError::Invalid(e.to_string()))?
                .filter(|_| ordered);
        install_seed(&mut state, scope, observed, index)?;
        state.next_id = state.next_id.max(last);
        Ok(())
    }
    /// Model a chosen inline result that already exists before the engine adopts it.
    pub fn seed_inline(&self, scope: &Scope, message: Message) -> Result<(), TransportError> {
        scope
            .validate()
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        message
            .validate()
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        let Target::Inline { id } = &scope.target else {
            return Err(TransportError::Invalid("inline scope required".into()));
        };
        message
            .validate_context(scope)
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        let mut state = self.lock()?;
        let messages = state.messages.entry(scope.clone()).or_default();
        if !messages.is_empty() {
            return Err(TransportError::Invalid(
                "inline result already exists".into(),
            ));
        }
        messages.push(ObservedMessage {
            widget: match &message.content {
                Content::Widget(value) => match &value.source {
                    crate::widget::Source::Shared { id, .. } => Some(id.clone()),
                    _ => None,
                },
                _ => None,
            },
            adopted: None,
            poll: None,
            remote: RemoteMessage::Inline(id.clone()),
            message,
        });
        Ok(())
    }
    pub fn external_delete(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
    ) -> Result<(), TransportError> {
        if let Some(messages) = self.lock()?.messages.get_mut(scope) {
            messages.retain(|m| &m.remote != remote);
        }
        Ok(())
    }

    fn apply_send(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
    ) -> Result<RemoteMessage, TransportError> {
        let mut state = self.lock()?;
        self.record(&mut state, scope, CallKind::Send, Some(operation))?;
        if let Some(error) = take_fault(&mut state, CallKind::Send, false) {
            return Err(error);
        }
        let state = &mut *state;
        let replay = if self.replay_safe {
            use std::collections::btree_map::Entry;
            match state.sends.entry(operation.0) {
                Entry::Occupied(entry) => {
                    let (old_scope, old_message, remote) = entry.get();
                    if old_scope != scope || old_message != message {
                        return Err(TransportError::Invalid(
                            "operation ID reused with different content".into(),
                        ));
                    }
                    return Ok(remote.clone());
                }
                Entry::Vacant(entry) => Some(entry),
            }
        } else {
            None
        };
        // Split the locked state so a vacant replay entry can be retained
        // across allocation of the ID and insertion of the visible message.
        let next_id = state
            .next_id
            .checked_add(1)
            .ok_or_else(|| TransportError::Invalid("simulation message IDs exhausted".into()))?;
        let id = MessageId(next_id);
        let remote = match &message.options.ephemeral {
            Some(options) => RemoteMessage::Ephemeral {
                id,
                receiver: options.receiver,
            },
            None => RemoteMessage::Chat(id),
        };
        if let Some(entry) = replay {
            entry.insert((scope.clone(), message.clone(), remote.clone()));
        }
        state.next_id = next_id;
        let observed = ObservedMessage {
            widget: simulated_widget_id(message, operation),
            adopted: None,
            poll: None,
            remote: remote.clone(),
            message: message.clone(),
        };
        if let Some(messages) = state.messages.get_mut(scope) {
            messages.push(observed);
        } else {
            state.messages.insert(scope.clone(), vec![observed]);
        }
        if let Some(error) = take_fault(state, CallKind::Send, true) {
            return Err(error);
        }
        Ok(remote)
    }
}

fn install_seed(
    state: &mut SimState,
    scope: &Scope,
    incoming: &[ObservedMessage],
    index: Option<usize>,
) -> Result<(), TransportError> {
    let mut new = Vec::new();
    let current = state.messages.get_mut(scope).unwrap_or(&mut new);
    if !current.is_empty() {
        // Check cross-batch provenance in final display order when known.
        // An ordinary contiguous insertion needs no remote identity scratch.
        let validation = match index {
            Some(index) => {
                let (before, after) = current.split_at(index);
                crate::adoption::validate_observed(before.iter().chain(incoming).chain(after))
            }
            None => crate::adoption::validate_observed(current.iter().chain(incoming)),
        };
        validation.map_err(|e| TransportError::Invalid(e.to_string()))?;
    }
    crate::adoption::insert_observations(current, incoming, index);
    if !new.is_empty() {
        state.messages.insert(scope.clone(), new);
    }
    Ok(())
}

fn take_fault(state: &mut SimState, kind: CallKind, after_apply: bool) -> Option<TransportError> {
    if state
        .faults
        .front()
        .is_some_and(|f| f.kind == kind && f.after_apply == after_apply)
    {
        state.faults.pop_front().map(|f| f.error)
    } else {
        None
    }
}

#[async_trait]
impl Acknowledger for SimulatedTransport {
    async fn acknowledge(
        &self,
        bot: BotId,
        query: &QueryId,
        answer: Answer<'_>,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError> {
        let toast = validate_answer(bot, query, None, answer)?;
        let check_cancellation = || {
            if cancel.is_cancelled() {
                Err(TransportError::Retryable(
                    "callback acknowledgement cancelled before dispatch".into(),
                ))
            } else {
                Ok(())
            }
        };
        check_cancellation()?;
        let mut state = self.state.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => {
                TransportError::Retryable("simulation busy before callback acknowledgement".into())
            }
            TryLockError::Poisoned(_) => {
                TransportError::Invalid("simulation state lock poisoned".into())
            }
        })?;
        check_cancellation()?;
        self.check_capacity(&state)?;
        state.acknowledgements.push(CallbackAcknowledgement {
            bot,
            query: query.clone(),
            toast: toast.map(str::to_owned),
        });
        Ok(())
    }
}

#[async_trait]
impl Transport for SimulatedTransport {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            replay_safe_sends: self.replay_safe,
        }
    }
    fn validate(&self, scope: &Scope, actions: ActionBatch<'_>) -> Result<(), TransportError> {
        if matches!(scope.target, Target::Guest { .. } | Target::Callback { .. })
            && !actions.is_empty()
        {
            return Err(TransportError::Unsupported(
                "query contexts require their dedicated answer operation".into(),
            ));
        }
        scope
            .validate()
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        for action in actions.iter() {
            match action {
                ActionRef::Send { message }
                | ActionRef::Edit { message, .. }
                | ActionRef::Adopt { message, .. } => {
                    message
                        .validate()
                        .map_err(|e| TransportError::Invalid(e.to_string()))?;
                    message
                        .validate_context(scope)
                        .map_err(|e| TransportError::Invalid(e.to_string()))?;
                }
                ActionRef::Delete { .. } => {}
            }
        }
        if matches!(scope.target, Target::Inline { .. })
            && actions
                .iter()
                .any(|action| matches!(action, ActionRef::Send { .. } | ActionRef::Delete { .. }))
        {
            return Err(TransportError::Unsupported(
                "inline messages only support edits".into(),
            ));
        }
        Ok(())
    }
    async fn send(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
    ) -> Result<RemoteMessage, TransportError> {
        self.apply_send(scope, operation, message)
    }
    async fn send_with_receipt(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
    ) -> Result<crate::receipt::SendReceipt, TransportError> {
        let remote = self.apply_send(scope, operation, message)?;
        Ok(crate::receipt::SendReceipt {
            remote,
            widget: simulated_widget_id(message, operation),
            poll: None,
            media: Vec::new(),
        })
    }
    async fn edit(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
        message: &Message,
        kind: EditKind,
    ) -> Result<(), TransportError> {
        let mut state = self.lock()?;
        self.record(&mut state, scope, CallKind::Edit, None)?;
        if let Some(error) = take_fault(&mut state, CallKind::Edit, false) {
            return Err(error);
        }
        let old = state
            .messages
            .get_mut(scope)
            .ok_or(TransportError::NotFound)?
            .iter_mut()
            .find(|m| &m.remote == remote)
            .ok_or(TransportError::NotFound)?;
        if crate::widget::is_state_edit(kind) {
            edit_widget_state(scope, old, message, kind)?;
        } else {
            let old = &mut old.message;
            if !old.keyboard.editable_to(&message.keyboard) {
                return Err(TransportError::Unsupported(
                    "reply markup or force-reply changes require replacement".into(),
                ));
            }
            let ephemeral = match (&message.options.ephemeral, remote) {
                (Some(options), RemoteMessage::Ephemeral { receiver, .. })
                    if options.receiver == *receiver =>
                {
                    true
                }
                (None, RemoteMessage::Chat(_) | RemoteMessage::Inline(_)) => false,
                _ => {
                    return Err(TransportError::Invalid(
                        "message delivery kind differs from existing remote message".into(),
                    ));
                }
            };
            message
                .keyboard
                .validate_context(scope, ephemeral)
                .map_err(|error| TransportError::Invalid(error.to_string()))?;
            if kind == EditKind::Caption {
                edit_caption(old, message)?;
            } else {
                let content_changed =
                    kind != EditKind::Keyboard && !old.content.wire_eq(&message.content);
                let keyboard_changed = old.keyboard != message.keyboard;
                if !content_changed && !keyboard_changed {
                    return Err(TransportError::NotModified);
                }
                // Text and media requests do not carry send options or local
                // identity/retention. An unchanged field needs no clone.
                if content_changed {
                    old.content.clone_from(&message.content);
                }
                if keyboard_changed {
                    old.keyboard.clone_from(&message.keyboard);
                }
            }
        }
        take_fault(&mut state, CallKind::Edit, true).map_or(Ok(()), Err)
    }
    async fn delete(&self, scope: &Scope, remote: &RemoteMessage) -> Result<(), TransportError> {
        let mut state = self.lock()?;
        self.record(&mut state, scope, CallKind::Delete, None)?;
        if let Some(error) = take_fault(&mut state, CallKind::Delete, false) {
            return Err(error);
        }
        let messages = state
            .messages
            .get_mut(scope)
            .ok_or(TransportError::NotFound)?;
        let index = messages
            .iter()
            .position(|m| &m.remote == remote)
            .ok_or(TransportError::NotFound)?;
        messages.remove(index);
        take_fault(&mut state, CallKind::Delete, true).map_or(Ok(()), Err)
    }
}

fn edit_caption(old: &mut Message, message: &Message) -> Result<(), TransportError> {
    fn presentation(content: &Content) -> Option<(&Text, bool)> {
        match content {
            Content::Media {
                caption,
                caption_above,
                ..
            } => Some((caption, *caption_above)),
            Content::PaidMedia(paid) => Some((&paid.caption, paid.caption_above)),
            Content::Widget(widget) => Some((&widget.caption, widget.caption_above)),
            _ => None,
        }
    }
    let invalid = || TransportError::Invalid("caption edit requires media content".into());
    let desired = presentation(&message.content).ok_or_else(invalid)?;
    let current = presentation(&old.content).ok_or_else(invalid)?;
    desired
        .0
        .validate(1024, true)
        .map_err(|error| TransportError::Invalid(error.to_string()))?;
    let keyboard_changed = old.keyboard != message.keyboard;
    if current != desired {
        let (caption, above) = match &mut old.content {
            Content::Media {
                caption,
                caption_above,
                ..
            } => (caption, caption_above),
            Content::PaidMedia(paid) => {
                let paid = std::sync::Arc::make_mut(paid);
                (&mut paid.caption, &mut paid.caption_above)
            }
            Content::Widget(widget) => {
                let widget = std::sync::Arc::make_mut(widget);
                (&mut widget.caption, &mut widget.caption_above)
            }
            _ => unreachable!("caption-bearing content was checked"),
        };
        caption.clone_from(desired.0);
        *above = desired.1;
    } else if !keyboard_changed {
        return Err(TransportError::NotModified);
    }
    if keyboard_changed {
        old.keyboard.clone_from(&message.keyboard);
    }
    Ok(())
}

fn edit_widget_state(
    scope: &Scope,
    old: &mut ObservedMessage,
    message: &Message,
    kind: EditKind,
) -> Result<(), TransportError> {
    let (Content::Widget(current), Content::Widget(desired)) =
        (&mut old.message.content, &message.content)
    else {
        return Err(crate::widget::control::invalid(
            "widget state edit requires widget content",
        ));
    };
    desired
        .validate()
        .and_then(|_| {
            desired.validate_context(
                scope,
                matches!(&old.remote, RemoteMessage::Ephemeral { .. }),
            )
        })
        .map_err(|error| TransportError::Invalid(error.to_string()))?;
    let (public, chat) = desired.state_patch(kind)?;
    let (old_public, old_chat) = current.state_patch(kind)?;
    let public_changed = public != old_public;
    let chat_changed = chat != old_chat;
    if !public_changed && !chat_changed {
        return Err(TransportError::NotModified);
    }
    let current = std::sync::Arc::make_mut(current);
    if public_changed && let crate::widget::Source::New { public_data, .. } = &mut current.source {
        *public_data = public.filter(|data| !data.is_empty()).map(str::to_owned);
    }
    if chat_changed {
        if chat == Some("") {
            current.chat_data = None;
        } else {
            current.chat_data.clone_from(&desired.chat_data);
        }
    }
    Ok(())
}

// Synthetic identities belong exclusively to this offline transport.
fn simulated_widget_id(message: &Message, operation: OperationId) -> Option<crate::widget::Id> {
    let Content::Widget(widget) = &message.content else {
        return None;
    };
    match &widget.source {
        crate::widget::Source::New { definition, .. } if definition.shared => {
            Some(crate::widget::Id::Native(operation.random_id()))
        }
        crate::widget::Source::Shared { id, .. } => Some(id.clone()),
        _ => None,
    }
}
