//! Inspect and explicitly resolve held payment fulfillment work.

use super::{Error, Key, Snapshot};
use crate::store::{OperationId, binary_payload_size};
use serde::{Deserialize, Serialize};

pub const MAX_REVIEWS: usize = 64;
pub const MAX_REVIEW_BYTES: usize = 65536;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Decision {
    Use,
    Exclude,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    /// Resume using the selected consistent evidence. Approval remains separate.
    Release,
    /// Suppress delivery or use the immutable approval's compensation after a
    /// confirmed grant. This is an application decision, not a Telegram refund.
    RejectPurchase,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub key: Key,
    pub id: OperationId,
    pub expected_revision: u64,
    /// Application-authenticated principal. This string does not grant authority.
    pub reviewer: String,
    pub reason: String,
    pub outcome: Outcome,
    /// Dispositions in the exact order of the inspected snapshot's service rows.
    pub observations: Vec<Decision>,
    /// Dispositions in the exact order of the inspected snapshot's history rows.
    pub history: Vec<Decision>,
}
impl Command {
    /// Release preserves the most recent release's selections and selects new
    /// rows. The first release starts with all rows selected. Rejection
    /// explicitly excludes every current row.
    pub fn for_snapshot(
        snapshot: &Snapshot,
        reviewer: String,
        reason: String,
        outcome: Outcome,
    ) -> Result<Self, Error> {
        let decision = if outcome == Outcome::Release {
            Decision::Use
        } else {
            Decision::Exclude
        };
        let previous = if outcome == Outcome::Release {
            snapshot
                .reviews
                .iter()
                .rev()
                .map(|record| &record.command)
                .find(|c| c.outcome == Outcome::Release)
        } else {
            None
        };
        let decisions = |prior: Option<&[Decision]>, len| {
            prior
                .unwrap_or_default()
                .iter()
                .copied()
                .chain(std::iter::repeat(decision))
                .take(len)
                .collect()
        };
        let command = Self {
            key: snapshot.key.clone(),
            id: OperationId::default(),
            expected_revision: snapshot.revision,
            reviewer,
            reason,
            outcome,
            observations: decisions(
                previous.map(|c| c.observations.as_slice()),
                snapshot.observations.len(),
            ),
            history: decisions(
                previous.map(|c| c.history.as_slice()),
                snapshot.history.len(),
            ),
        };
        command.validate()?;
        Ok(command)
    }
    pub fn validate(&self) -> Result<(), Error> {
        self.key.validate()?;
        let count = self.evidence_count();
        if self.id.0.is_nil()
            || !(1..=1024).contains(&count)
            || self.reviewer.trim().is_empty()
            || self.reviewer.len() > 256
            || self.reviewer.chars().any(char::is_control)
            || self.reason.trim().is_empty()
            || self.reason.len() > 4096
            || self
                .observations
                .iter()
                .chain(&self.history)
                .any(|d| *d == Decision::Use)
                != (self.outcome == Outcome::Release)
        {
            return Err(Error::Invalid);
        }
        binary_payload_size(self, MAX_REVIEW_BYTES)
            .map(drop)
            .map_err(Error::from)
    }

    fn evidence_count(&self) -> usize {
        self.observations.len().saturating_add(self.history.len())
    }

    fn allows_growth(&self, revision: u64, observations: usize, history: usize) -> bool {
        let Some(gap) = revision.checked_sub(self.expected_revision) else {
            return false;
        };
        // One revision is used to apply this review. Each newly appended row
        // needs another revision; a review must not silently omit older rows.
        observations >= self.observations.len()
            && history >= self.history.len()
            && ((observations + history - self.evidence_count()) as u64) < gap
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub command: Command,
    /// Assigned by the ledger, retained unchanged when a command is replayed.
    pub recorded_at_ms: u64,
}
super::redacted!(Command, Record);

pub(super) fn use_observation(reviews: &[Record], index: usize) -> bool {
    reviews
        .last()
        .and_then(|r| r.command.observations.get(index))
        .is_none_or(|d| *d == Decision::Use)
}
pub(super) fn use_history(reviews: &[Record], index: usize) -> bool {
    reviews
        .last()
        .and_then(|r| r.command.history.get(index))
        .is_none_or(|d| *d == Decision::Use)
}
pub(super) fn validate(snapshot: &Snapshot) -> Result<(), Error> {
    if snapshot.reviews.len() > MAX_REVIEWS {
        return Err(Error::Invalid);
    }
    let mut previous: Option<&Command> = None;
    for (index, record) in snapshot.reviews.iter().enumerate() {
        let c = &record.command;
        c.validate()?;
        if c.key != snapshot.key
            || c.evidence_count() as u64 - 1 > c.expected_revision
            || snapshot.reviews[..index]
                .iter()
                .any(|r| r.command.id == c.id)
        {
            return Err(Error::Invalid);
        }
        if previous.is_some_and(|p| {
            !p.allows_growth(c.expected_revision, c.observations.len(), c.history.len())
        }) {
            return Err(Error::Invalid);
        }
        previous = Some(c);
    }
    if previous.is_some_and(|p| {
        !p.allows_growth(
            snapshot.revision,
            snapshot.observations.len(),
            snapshot.history.len(),
        )
    }) {
        return Err(Error::Invalid);
    }
    Ok(())
}
