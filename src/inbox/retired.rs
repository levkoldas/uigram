//! Explicit maintenance for inboxes at confirmed migration sources.
//!
//! Review one atomic snapshot, then discard only its exact queue head. An event's
//! ID can be admitted again after receipt expiry; its monotonic sequence protects
//! that newer entry from a stale maintenance request. No event is moved or run.

use super::{Inbox, InboxScope, Partition, ReceiptOutcome, Wake};
use crate::{
    event::EventId,
    lifecycle::handoff,
    model::Scope,
    scheduler::{JobId, Limits, Mutation},
    store::{OperationId, RecordChange, StoreError},
};

/// Handoff confirmation and retained input read from the same source record.
#[derive(Clone)]
pub struct Snapshot {
    pub handoff: handoff::Receipt,
    pub inbox: Partition,
}
crate::stars::redacted!(Snapshot);

impl Inbox {
    /// Inspect a confirmed retired source without dispatching or pruning input.
    /// Missing, unfinished, aborted or mismatched handoffs return `Conflict`.
    pub async fn inspect_retired(
        &self,
        scope: &Scope,
        handoff: OperationId,
    ) -> Result<Snapshot, StoreError> {
        let (record, receipt) = self
            .timed(self.repository.backend().load_retired_inbox(scope, handoff))
            .await?;
        Ok(Snapshot {
            handoff: receipt,
            inbox: record.inbox,
        })
    }

    /// Explicitly discard the exact reviewed head of a confirmed retired source.
    /// Accepts ready or held entries. Matching queued jobs become cancelled,
    /// including recurring jobs; other entries and schedules remain untouched.
    ///
    /// The normal bounded `Discarded` receipt is retained. A stale request,
    /// including a repeat after a successful discard, returns `Conflict` and
    /// cannot remove the next entry. A storage error/timeout may follow a commit:
    /// inspect again to reconcile the queue and retained receipts before acting.
    /// This does not resolve or remove any outbound operation or render state.
    pub async fn discard_retired(
        &self,
        scope: &Scope,
        handoff: OperationId,
        sequence: u64,
        id: &EventId,
    ) -> Result<(), StoreError> {
        self.decide(
            InboxScope::Retired(scope, handoff),
            Wake::OnWrite,
            |record| {
                let now = self.now();
                let partition = record.view();
                let entry = partition
                    .queue
                    .front()
                    .filter(|entry| entry.sequence == sequence && &entry.envelope.id == id)
                    .ok_or(StoreError::Conflict)?;
                if &entry.envelope.scope != scope {
                    return Err(StoreError::Corrupt(
                        "inbox head does not belong to its scope record".into(),
                    ));
                }
                self.finish(&mut record.to_mut().inbox, now, ReceiptOutcome::Discarded)?;
                Ok(RecordChange::Write(()))
            },
        )
        .await
    }

    pub(crate) async fn cancel_retired_job(
        &self,
        scope: &Scope,
        handoff: OperationId,
        id: JobId,
        limits: &Limits,
    ) -> Result<(), StoreError> {
        let change = Mutation::Cancel(id);
        self.decide(
            InboxScope::Retired(scope, handoff),
            Wake::OnWrite,
            |record| {
                if let Some(plan) = change.prepare(
                    record.view(),
                    limits,
                    crate::scheduler::ExistingJob::Replace,
                )? {
                    plan.apply(&mut record.to_mut().inbox);
                    Ok(RecordChange::Write(()))
                } else {
                    Ok(RecordChange::ReadOnly(()))
                }
            },
        )
        .await
    }
}
