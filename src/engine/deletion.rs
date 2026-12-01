use super::*;
use crate::{
    deletion::{Application, Policy, ValidatedIds},
    event::{Envelope, Event},
    receipt::Protocol,
};

impl Engine {
    /// Apply trusted native deletion evidence to one explicitly selected scope.
    /// This commits state without sending, editing, deleting or draining the outbox.
    /// Authorization and selecting all affected viewports remain application work.
    /// With an inbox fence, pass the original admitted deletion and wire evidence.
    /// Ephemeral notices lack recipient authority and cannot be applied here.
    /// Use [`Policy::RemoveDesired`] for a deleted imported message that is still
    /// desired; a replacement cannot be sent under its reserved key.
    pub async fn observe_deletions(
        &self,
        scope: &Scope,
        envelope: &Envelope,
        application: Application,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        let ids = envelope
            .validate_scope_with_deletion_ids()
            .map_err(PlanError::from)?;
        let (Event::MessagesDeleted { deleted }, Some(ids)) = (&envelope.event, ids) else {
            return Err(invalid("native message deletion evidence required"));
        };
        deleted
            .validate_destination(scope)
            .map_err(PlanError::from)?;
        // The envelope validator already checked the wire format and bytes when present.
        if envelope.raw.is_none()
            || self
                .transport
                .media_protocol()
                .is_some_and(|p| p != Protocol::Native)
        {
            return Err(invalid(
                "deletion and renderer require matching native provenance",
            ));
        }
        if application.fence.is_some() && envelope.scope != *scope {
            return Err(invalid(
                "an inbox fence cannot authorize another destination scope",
            ));
        }
        self.run(
            scope,
            None,
            None,
            Some(Reconciliation::Deletion {
                source: envelope,
                ids,
                application,
            }),
            None,
            cancel,
        )
        .await
    }
}

pub(super) fn require_source(
    inbox: InboxView<'_>,
    fence: crate::inbox::EventFence,
    now: u64,
    source: &Envelope,
) -> Result<(), EngineError> {
    let entry = inbox.require_fence(fence, now)?;
    let admitted = &entry.envelope;
    if entry.job.is_some()
        || admitted.scope != source.scope
        || admitted.id != source.id
        || admitted.event != source.event
        || admitted.raw != source.raw
    {
        return Err(invalid(
            "deletion evidence does not match the claimed inbox event",
        ));
    }
    Ok(())
}

pub(super) fn remove_observed(
    state: &mut State,
    revision: u64,
    ids: &ValidatedIds<'_>,
    application: Application,
) -> Result<bool, EngineError> {
    if ids.is_empty() {
        return Ok(false);
    }
    let mut contains = ids.matcher(state.observed.len());
    let mut deleted = move |m: &ObservedMessage| match m.remote {
        RemoteMessage::Chat(id) => contains(id),
        _ => false,
    };
    let Some(first) = state.observed.iter().position(&mut deleted) else {
        return Ok(false); // Replay must not remove a replacement under the same logical key.
    };
    if revision != application.expected_revision {
        return Err(StoreError::Conflict.into());
    }
    if !state.pending.is_empty() {
        return Err(invalid(
            "settle pending rendering before applying a deletion",
        ));
    }
    let needs_reconcile = match application.policy {
        Policy::KeepDesired => keep_desired_reconciliation(state, first, deleted)?,
        Policy::RemoveDesired => state.needs_reconcile,
    };
    state.generation = state
        .generation
        .checked_add(1)
        .ok_or_else(|| EngineError::Configuration("generation exhausted".into()))?;
    if let (Policy::RemoveDesired, Some(desired)) = (application.policy, &mut state.desired)
        && !desired.messages.is_empty()
    {
        let mut keys = state
            .observed
            .extract_if(first.., |message| deleted(message))
            .map(|message| message.message.key);
        let first_key = keys.next().expect("first observation matched");
        if let Some(second_key) = keys.next() {
            let mut removed = Vec::from([first_key, second_key]);
            removed.extend(keys);
            removed.sort_unstable();
            desired
                .messages
                .retain(|m| removed.binary_search(&m.key).is_err());
        } else {
            desired.messages.retain(|m| m.key != first_key);
        }
    } else {
        state
            .observed
            .extract_if(first.., |message| deleted(message))
            .for_each(drop);
    }
    state.needs_reconcile = needs_reconcile;
    // Only members of the already validated observation set were removed;
    // reservations, surviving provenance and album memberships are unchanged.
    // The backend still validates the written record.
    Ok(true)
}

fn keep_desired_reconciliation(
    state: &State,
    first: usize,
    mut deleted: impl FnMut(&ObservedMessage) -> bool + Copy,
) -> Result<bool, EngineError> {
    let mut reconcile = state.needs_reconcile;
    let Some(desired) = &state.desired else {
        return Ok(reconcile);
    };
    let imports = !state.adoptions.is_empty();
    let mut wanted = desired.messages.as_slice();
    if wanted.is_empty() || (reconcile && !imports) {
        return Ok(reconcile);
    }
    let matched = |old: &ObservedMessage| {
        if old.adopted.is_some() {
            Err(invalid(
                "deleted imported messages still desired require RemoveDesired",
            ))
        } else {
            Ok(true)
        }
    };
    // A settled desired screen is normally a subsequence of observations:
    // retained-only observations can be interleaved. Prove that order as we
    // walk it; an earlier missing edit can leave desired keys without a row.
    let mut scan = deleted;
    for (index, old) in state.observed.iter().enumerate() {
        let Some((next, rest)) = wanted.split_first() else {
            break;
        };
        if next.key == old.message.key {
            wanted = rest;
            if index >= first && (!reconcile || old.adopted.is_some()) && scan(old) {
                reconcile = matched(old)?;
                if !imports {
                    return Ok(reconcile);
                }
            }
        }
    }
    if wanted.is_empty() {
        return Ok(reconcile);
    }
    // After an order miss, use exact membership for the remaining desired
    // keys. The affected index is bounded by the validated deletion notice.
    let mut affected = state.observed[first..]
        .iter()
        .filter(|old| (!reconcile || old.adopted.is_some()) && deleted(old));
    let Some(first) = affected.next() else {
        return Ok(reconcile);
    };
    if let Some(second) = affected.next() {
        let mut rows = Vec::from([first, second]);
        rows.extend(affected);
        rows.sort_unstable_by(|a, b| a.message.key.cmp(&b.message.key));
        for message in wanted {
            if let Ok(index) = rows.binary_search_by(|old| old.message.key.cmp(&message.key)) {
                reconcile = matched(rows[index])?;
                if !imports {
                    break;
                }
            }
        }
        Ok(reconcile)
    } else if wanted.iter().any(|new| new.key == first.message.key) {
        matched(first)
    } else {
        Ok(reconcile)
    }
}

fn invalid(reason: &str) -> EngineError {
    EngineError::Resolution(reason.into())
}
