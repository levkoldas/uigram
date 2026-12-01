//! Explicit managed-screen and conversational-turn ownership.
//!
//! A completed turn stays in Telegram when the next turn begins. Its messages are
//! released from automatic rendering, not deleted or kept in an ever-growing
//! observed-message vector. The durable high-water mark prevents an old turn from
//! becoming current again. Applications own transcript retention independently.
use std::num::NonZeroU64;

use serde::{Deserialize, Serialize, Serializer, ser::SerializeStruct};

use crate::{event::EventId, model::Target};

/// Strictly increasing within one scope, independent of Telegram update IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Turn(NonZeroU64);

impl Turn {
    pub fn new(value: u64) -> Result<Self, Error> {
        NonZeroU64::new(value).map(Self).ok_or(Error::InvalidTurn)
    }

    pub fn get(self) -> u64 {
        self.0.get()
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Policy {
    /// Reconcile one managed screen, including its explicit retention policies.
    #[default]
    Managed,
    /// Reconcile only the current reply. Earlier turns are no longer owned by it.
    Conversation { turn: Turn },
}

/// A requested ownership change; omitting a request keeps the current policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request {
    Managed,
    /// Allocate the next turn atomically with the screen intent. Bind an event ID
    /// when redelivery must resume this intent instead of starting another turn.
    BeginConversation,
    /// Edit the current turn or start a strictly newer application-supplied turn.
    Conversation {
        turn: Turn,
    },
}

/// Bounded ownership metadata. Retired turn payloads do not accumulate here.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "StoredCursor")]
pub struct Cursor {
    policy: Policy,
    last_turn: u64,
    started_by: Option<EventId>,
}

#[derive(Deserialize)]
struct StoredCursor {
    policy: Policy,
    last_turn: u64,
    #[serde(default)]
    started_by: Option<EventId>,
}

impl TryFrom<StoredCursor> for Cursor {
    type Error = Error;

    fn try_from(value: StoredCursor) -> Result<Self, Self::Error> {
        if let Policy::Conversation { turn } = value.policy
            && turn.get() != value.last_turn
        {
            return Err(Error::InvalidCursor);
        }
        if value.started_by.as_ref().is_some_and(|id| !valid_event(id))
            || (value.policy == Policy::Managed && value.started_by.is_some())
        {
            return Err(Error::InvalidCursor);
        }
        Ok(Self {
            policy: value.policy,
            last_turn: value.last_turn,
            started_by: value.started_by,
        })
    }
}

impl Serialize for Cursor {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // The original `serde(into)` serialized the converted StoredCursor.
        let has_event = self.started_by.is_some();
        let mut value = serializer.serialize_struct("StoredCursor", 2 + usize::from(has_event))?;
        value.serialize_field("policy", &self.policy)?;
        value.serialize_field("last_turn", &self.last_turn)?;
        if has_event {
            value.serialize_field("started_by", &self.started_by)?;
        } else {
            value.skip_field("started_by")?;
        }
        value.end()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("conversation turn must be positive")]
    InvalidTurn,
    #[error("conversation turn counter is exhausted")]
    Exhausted,
    #[error("conversation turn {requested} is retired; latest turn is {latest}")]
    Retired { requested: u64, latest: u64 },
    #[error("persisted conversation policy differs from its high-water mark")]
    InvalidCursor,
    #[error("conversation turns require a chat target")]
    UnsupportedTarget,
    #[error("the replayed event's rendering intent is no longer current")]
    ReplayedPolicy,
    #[error("rendering event identity must contain 1 through 256 bytes")]
    InvalidEventIdentity,
}

fn valid_event(id: &EventId) -> bool {
    !id.0.is_empty() && id.0.len() <= 256
}

pub(crate) struct Decision {
    pub cursor: Cursor,
    /// Only after all previous pending work is settled may the engine release
    /// current observed messages and navigation history without deleting them.
    pub retire: bool,
}

impl Cursor {
    pub fn policy(&self) -> Policy {
        self.policy
    }

    pub fn last_turn(&self) -> u64 {
        self.last_turn
    }

    /// Event that began the active conversation turn, when supplied. This is
    /// provenance for replay, not an actor or an authorization decision.
    pub fn started_by(&self) -> Option<&EventId> {
        self.started_by.as_ref()
    }

    /// A proposal only. Use an expected revision when committing it, or request
    /// `BeginConversation` to allocate under the engine's existing render lease.
    pub fn next_turn(&self) -> Result<Turn, Error> {
        self.last_turn
            .checked_add(1)
            .ok_or(Error::Exhausted)
            .and_then(Turn::new)
    }

    pub(crate) fn validate_target(&self, target: &Target) -> Result<(), Error> {
        if matches!(self.policy, Policy::Conversation { .. })
            && !matches!(target, Target::Chat { .. })
        {
            return Err(Error::UnsupportedTarget);
        }
        Ok(())
    }

    pub(crate) fn check_replay(&self, request: Option<Request>, id: &EventId) -> Result<(), Error> {
        let current = match request {
            None => true,
            Some(Request::Managed) => self.policy == Policy::Managed,
            Some(Request::BeginConversation) => {
                matches!(self.policy, Policy::Conversation { .. })
                    && self.started_by.as_ref() == Some(id)
            }
            Some(Request::Conversation { turn }) => self.policy == Policy::Conversation { turn },
        };
        if current {
            Ok(())
        } else {
            Err(Error::ReplayedPolicy)
        }
    }

    pub(crate) fn decide(
        &self,
        request: Option<Request>,
        event: Option<&EventId>,
    ) -> Result<Decision, Error> {
        if event.is_some_and(|id| !valid_event(id)) {
            return Err(Error::InvalidEventIdentity);
        }
        let policy = match request {
            None => self.policy,
            Some(Request::Managed) => Policy::Managed,
            Some(Request::BeginConversation) => Policy::Conversation {
                turn: self.next_turn()?,
            },
            Some(Request::Conversation { turn }) => Policy::Conversation { turn },
        };
        if let Policy::Conversation { turn } = policy
            && policy != self.policy
            && turn.get() <= self.last_turn
        {
            return Err(Error::Retired {
                requested: turn.get(),
                latest: self.last_turn,
            });
        }
        Ok(Decision {
            cursor: Self {
                policy,
                last_turn: match policy {
                    Policy::Managed => self.last_turn,
                    Policy::Conversation { turn } => turn.get(),
                },
                started_by: if policy == self.policy {
                    self.started_by.clone()
                } else if matches!(policy, Policy::Conversation { .. }) {
                    event.cloned()
                } else {
                    None
                },
            },
            retire: policy != self.policy,
        })
    }
}
