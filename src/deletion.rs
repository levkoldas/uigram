//! Native deletion evidence and explicit retained-screen reconciliation.
use crate::model::{BotId, MessageId, Peer, Scope, Target, ValidationError};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// Local observation bound, not a Telegram deletion quota.
pub const MAX_IDS: usize = 4096;

/// Message ID namespaces are independent of update sequence numbers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Domain {
    /// The bot account's private-chat/basic-group message sequence. No peer is supplied.
    Common,
    Channel {
        id: i64,
    },
    /// The update supplies neither receiver nor topic. It may also affect welcome templates.
    Ephemeral {
        peer: Peer,
    },
}

/// Original deletion evidence. Envelope routing does not supply missing source fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Messages {
    pub bot: BotId,
    pub domain: Domain,
    /// Original order; an empty list can accompany a sequence advance.
    pub ids: Vec<MessageId>,
}

pub(crate) enum ValidatedIds<'a> {
    Ascending(Cow<'a, [MessageId]>),
    Descending(&'a [MessageId]),
}

impl ValidatedIds<'_> {
    pub(crate) fn is_empty(&self) -> bool {
        // Only the ascending representation can be empty.
        matches!(self, Self::Ascending(ids) if ids.is_empty())
    }

    pub(crate) fn contains(&self, id: MessageId) -> bool {
        match self {
            Self::Ascending(ids) => ids.binary_search(&id).is_ok(),
            Self::Descending(ids) => ids.binary_search_by(|candidate| id.cmp(candidate)).is_ok(),
        }
    }

    /// Probe in display order. Comparable-sized lists can share a single
    /// increasing cursor; a reordering falls back to independent lookups.
    pub(crate) fn matcher(&self, observations: usize) -> impl FnMut(MessageId) -> bool + Copy + '_ {
        let (ids, descending) = match self {
            Self::Ascending(ids) => (ids.as_ref(), false),
            Self::Descending(ids) => (*ids, true),
        };
        let bounds = ids.first().zip(ids.last()).map(|(&first, &last)| {
            if descending {
                (last, first)
            } else {
                (first, last)
            }
        });
        let mut merge = ids.len() > 8 && observations >= ids.len().div_ceil(2);
        let mut previous = None;
        let mut cursor = 0;
        move |id| {
            if !bounds.is_some_and(|(first, last)| first <= id && id <= last) {
                return false;
            }
            if !merge || previous.is_some_and(|previous| previous > id) {
                merge = false;
                return self.contains(id);
            }
            previous = Some(id);
            while cursor < ids.len() {
                let index = if descending {
                    ids.len() - 1 - cursor
                } else {
                    cursor
                };
                let candidate = ids[index];
                if candidate >= id {
                    return candidate == id;
                }
                cursor += 1;
            }
            false
        }
    }
}

impl Messages {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.validated_ids().map(drop)
    }

    pub(crate) fn validated_ids(&self) -> Result<ValidatedIds<'_>, ValidationError> {
        let invalid = ValidationError::Reply("invalid deletion observation");
        if self.bot.0 <= 0
            || self.ids.len() > MAX_IDS
            || matches!(self.domain, Domain::Channel { id } if id <= 0)
            || matches!(self.domain, Domain::Ephemeral { peer } if peer.bare_id() <= 0)
            || self.ids.first().is_some_and(|id| id.0 <= 0)
        {
            return Err(invalid);
        }
        let ids = self.ids.as_slice();
        if matches!(ids, [first, second, ..] if first > second) {
            if ids.is_sorted_by(|a, b| a > b) {
                // The smallest ID is last in descending order.
                if ids.last().is_some_and(|id| id.0 <= 0) {
                    return Err(invalid);
                }
                return Ok(ValidatedIds::Descending(ids));
            }
        } else if ids.is_sorted_by(|a, b| a < b) {
            return Ok(ValidatedIds::Ascending(Cow::Borrowed(ids)));
        }
        let mut sorted = ids.to_vec();
        sorted.sort_unstable();
        if sorted[0].0 <= 0 || sorted.array_windows::<2>().any(|[a, b]| a == b) {
            return Err(invalid);
        }
        Ok(ValidatedIds::Ascending(Cow::Owned(sorted)))
    }

    pub(crate) fn validate_destination(&self, scope: &Scope) -> Result<(), ValidationError> {
        scope.validate()?;
        let matching = self.bot == scope.bot
            && match (&self.domain, &scope.target) {
                (
                    Domain::Common,
                    Target::Chat {
                        peer: Peer::User(_) | Peer::Group(_),
                        business_connection: None,
                        direct_topic: None,
                        native_topic: None,
                        ..
                    },
                ) => true,
                // Channel IDs are shared across accounts and business connections.
                (
                    Domain::Channel { id },
                    Target::Chat {
                        peer: Peer::Channel(peer),
                        direct_topic: None,
                        ..
                    },
                ) => id == peer,
                _ => false,
            };
        if !matching {
            return Err(ValidationError::Reply(
                "deletion namespace cannot identify this destination",
            ));
        }
        Ok(())
    }
}

/// Application choice after an authoritative ordinary-message deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Policy {
    /// Keep current intent; a later render/recover may send a replacement.
    /// Deleting an observation outside the desired screen adds no render work.
    KeepDesired,
    /// Remove matched observed keys from the current desired screen as well.
    /// Previously outstanding reconciliation still applies to the remaining screen.
    RemoveDesired,
}

#[derive(Debug, Clone, Copy)]
pub struct Application {
    pub policy: Policy,
    pub expected_revision: u64,
    /// Only for an event admitted into the destination scope's own inbox.
    pub fence: Option<crate::inbox::EventFence>,
}
