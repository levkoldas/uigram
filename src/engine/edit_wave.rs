use crate::{model::*, plan::*, store::*};

use super::ObservedCursor;

pub(super) const WIDTH: usize = 4;

pub(super) fn eligible_target(target: &Target) -> bool {
    matches!(
        target,
        Target::Chat {
            business_connection: None,
            direct_topic: None,
            native_topic: None,
            ..
        }
    )
}

fn editable_text(message: &Message) -> bool {
    matches!(message.content, Content::Text { .. } | Content::Rich(_))
        && message.options == SendOptions::default()
}

fn edit_remote(
    operation: &PendingOperation,
    observed: &[ObservedMessage],
    cursor: &mut ObservedCursor,
) -> Option<MessageId> {
    let Action::Edit {
        remote: remote @ RemoteMessage::Chat(id),
        message,
        kind: kind @ (EditKind::Text | EditKind::Keyboard),
    } = &operation.planned.action
    else {
        return None;
    };
    if id.0 <= 0 || !editable_text(message) {
        return None;
    }
    let entry = &observed[cursor.find(observed, remote)?];
    (entry.adopted.is_none()
        && entry.widget.is_none()
        && entry.poll.is_none()
        && entry.message.retention != Retention::Immutable
        && entry.message.key == message.key
        && editable_text(&entry.message)
        && entry.message.keyboard.editable_to(&message.keyboard)
        // Telegram only changes markup for this operation, but settlement
        // installs the whole proposed snapshot.
        && (*kind != EditKind::Keyboard || entry.message.content.wire_eq(&message.content)))
    .then_some(*id)
}

/// Inspect only the consecutive ready prefix, starting from the last settled
/// observation. The hint is copied so probing cannot advance settlement.
pub(super) fn ready_prefix(state: &State, now_ms: u64, mut cursor: ObservedCursor) -> usize {
    // A single edit always uses serial dispatch; don't scan observations for it.
    if state.pending.len() < 2 {
        return 0;
    }
    let mut remotes = [MessageId(0); WIDTH];
    for (index, operation) in state.pending.iter().take(WIDTH).enumerate() {
        if operation.delivery != DeliveryState::Ready
            || operation.attempts != 0
            || operation.not_before_ms.as_millis() > u128::from(now_ms)
        {
            return index;
        }
        let Some(remote) = edit_remote(operation, &state.observed, &mut cursor) else {
            return index;
        };
        if remotes[..index].contains(&remote) {
            return index;
        }
        remotes[index] = remote;
    }
    state.pending.len().min(WIDTH)
}

pub(crate) fn validate_edit_wave(state: &State) -> Result<(), StoreError> {
    let EditWave::Active { remaining, .. } = state.edit_wave else {
        return Ok(());
    };
    let corrupt = || StoreError::Corrupt("invalid active render edit wave".into());
    if !(1..=WIDTH).contains(&remaining)
        || state.pending.len() < remaining
        || state.needs_reconcile
        || state.inline_initialization.is_some()
    {
        return Err(corrupt());
    }
    let mut remotes = [MessageId(0); WIDTH];
    let mut cursor = ObservedCursor::default();
    for (index, operation) in state.pending.iter().take(remaining).enumerate() {
        let remote = edit_remote(operation, &state.observed, &mut cursor).ok_or_else(corrupt)?;
        if operation.attempts == 0 || operation.id.0.is_nil() || remotes[..index].contains(&remote)
        {
            return Err(corrupt());
        }
        remotes[index] = remote;
    }
    Ok(())
}

/// The missing observation is already removed. Keep the unissued tail until
/// every attempted edit settles, then discard it in the same checkpoint.
pub(super) fn settle(state: &mut State, settled: usize, missing: bool) -> Result<(), StoreError> {
    let missing = match state.edit_wave {
        EditWave::Idle => missing,
        EditWave::Active {
            remaining,
            missing: previous,
        } => {
            let remaining = remaining - settled;
            let missing = missing || previous;
            if remaining != 0 {
                state.edit_wave = EditWave::Active { remaining, missing };
                return Ok(());
            }
            state.edit_wave = EditWave::Idle;
            missing
        }
    };
    if missing {
        if state
            .pending
            .iter()
            .any(|op| op.attempts != 0 || op.delivery != DeliveryState::Ready)
        {
            return Err(StoreError::Corrupt(
                "render reconciliation would discard an attempted operation".into(),
            ));
        }
        state.pending.clear();
        state.needs_reconcile = true;
    }
    Ok(())
}
