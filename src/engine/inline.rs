//! Establish an inline message by editing it while its previous content is unknown.
use super::*;

fn full_edit(message: &Message) -> Result<EditKind, StoreError> {
    if message.options != SendOptions::default()
        || !matches!(
            message.keyboard,
            Keyboard::Inline {
                force_reply: false,
                ..
            }
        )
    {
        return Err(StoreError::Invalid(
            "initial inline edit cannot establish send-time options".into(),
        ));
    }
    match &message.content {
        Content::Text { .. } | Content::Rich(_) => Ok(EditKind::Text),
        Content::Media { .. } => Ok(EditKind::Media),
        _ => Err(StoreError::Invalid("initial inline edit needs complete editable text, rich content or media; other content requires independent evidence".into())),
    }
}

pub(crate) fn validate_initialization(state: &State) -> Result<(), StoreError> {
    let Some(id) = state.inline_initialization else {
        return Ok(());
    };
    let invalid = || StoreError::Corrupt("invalid initial inline edit state".into());
    let Some(operation) = state.pending.front() else {
        return Err(invalid());
    };
    let Some(screen) = &state.desired else {
        return Err(invalid());
    };
    let Action::Edit {
        remote: RemoteMessage::Inline(remote),
        message,
        kind,
    } = &operation.planned.action
    else {
        return Err(invalid());
    };
    if id.0.is_nil()
        || id != operation.id
        || state.pending.len() != 1
        || state.generation == 0
        || operation.generation != state.generation
        || !state.observed.is_empty()
        || !state.adoptions.is_empty()
        || !state.history.is_empty()
        || state.needs_reconcile
        || remote.is_empty()
        || remote.len() > 8192
        || screen.messages.as_slice() != std::slice::from_ref(message)
        || screen.validate().is_err()
        || state.rendering.policy() != crate::rendering::Policy::Managed
        || full_edit(message).ok() != Some(*kind)
    {
        return Err(invalid());
    }
    Ok(())
}

impl Engine {
    /// Establish content by a confirmed full edit, without assuming the callback
    /// describes the current message. The application authorizes this exact scope.
    /// Existing managed screens cannot be overwritten by initialization. Recover
    /// a pending first edit with this exact request or `Engine::recover`.
    pub async fn establish_inline(
        &self,
        scope: &Scope,
        screen: Screen,
        expected_revision: u64,
        fence: Option<crate::inbox::EventFence>,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        self.establish_inline_before(scope, screen, expected_revision, fence, None, cancel)
            .await
    }

    pub(crate) async fn establish_inline_before(
        &self,
        scope: &Scope,
        screen: Screen,
        expected_revision: u64,
        fence: Option<crate::inbox::EventFence>,
        cutoff: Option<Instant>,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        screen.validate().map_err(PlanError::from)?;
        let message = match (&scope.target, screen.messages.as_slice()) {
            (Target::Inline { id }, [message]) if !id.is_empty() && id.len() <= 8192 => message,
            _ => {
                return Err(EngineError::Resolution(
                    "initial inline edit requires one message and its actual inline target".into(),
                ));
            }
        };
        full_edit(message)?;
        self.run_with_revision(
            scope,
            None,
            RunPolicy::Transition {
                expected: None,
                cutoff,
            },
            Some(Reconciliation::InlineEdit(screen, expected_revision, fence)),
            None,
            cancel,
        )
        .await
        .map(|(_, state)| state)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn establish_owned(
        &self,
        scope: &Scope,
        lease: LeaseToken,
        mut revision: u64,
        mut state: State,
        screen: Screen,
        expected_revision: u64,
        fence: Option<crate::inbox::EventFence>,
        cutoff: Option<Instant>,
        cancel: &CancellationToken,
    ) -> Result<(State, Finish), EngineError> {
        let (Target::Inline { id }, [message]) = (&scope.target, screen.messages.as_slice()) else {
            unreachable!("validated before the lease")
        };
        if state.desired.as_ref() == Some(&screen)
            && matches!(
                state.observed.as_slice(),
                [ObservedMessage {
                    widget: None,
                    adopted: None,
                    poll: None,
                    remote: RemoteMessage::Inline(remote),
                    message: current,
                }] if remote == id && current == message
            )
            && state.pending.is_empty()
        {
            return Ok((state, Finish::Release(revision)));
        }
        let admission = DrainAdmission::defer_if(fence.is_some());
        let mode = if state.inline_initialization.is_some() {
            if state.desired.as_ref() != Some(&screen) {
                return Err(EngineError::Resolution(
                    "initial inline edit belongs to different intent".into(),
                ));
            }
            DrainMode::Recover(admission)
        } else {
            if state.desired.is_some()
                || !state.observed.is_empty()
                || !state.pending.is_empty()
                || !state.history.is_empty()
                || !state.adoptions.is_empty()
                || state.needs_reconcile
            {
                return Err(EngineError::Resolution(
                    "inline scope already has managed state".into(),
                ));
            }
            if revision != expected_revision {
                return Err(StoreError::Conflict.into());
            }
            check_proposal_deadline(cutoff)?;
            let plan = Plan {
                actions: vec![PlannedAction {
                    action: Action::Edit {
                        remote: RemoteMessage::Inline(id.clone()),
                        message: message.clone(),
                        kind: full_edit(message)?,
                    },
                    reason: ActionReason::InitializeInline,
                }],
            };
            self.preflight(scope, plan.action_batch(), cancel, cutoff)
                .await?;
            state.generation = state
                .generation
                .checked_add(1)
                .ok_or_else(|| EngineError::Configuration("generation exhausted".into()))?;
            state.desired = Some(screen);
            state.pending = journal(plan, state.generation);
            state.inline_initialization = Some(state.pending[0].id);
            validate_initialization(&state)?;
            let effects = CommitEffects {
                event_fence: fence,
                cutoff,
                ..Default::default()
            };
            (revision, state) = self
                .save_intent(scope, (lease, revision), state, cancel, &effects)
                .await?;
            DrainMode::Prepared(admission)
        };
        let drained = self
            .drain(scope, lease, &mut revision, &mut state, mode, cancel)
            .await?;
        Ok((state, drained.finish.unwrap_or(Finish::Release(revision))))
    }
}
