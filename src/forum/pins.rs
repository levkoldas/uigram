//! Native forum-level pin observations, independent of topic service messages.
use crate::model::{MessageId, Peer, ValidationError};
use serde::{Deserialize, Serialize};

/// Local resource bound, not Telegram's configurable pin quota.
pub const MAX_TOPICS: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Kind {
    /// A single membership change supplies no complete ordering.
    Topic { topic: MessageId, pinned: bool },
    /// `None` means the list changed without supplying its order. `Some([])`
    /// explicitly reports no pinned topics. A present list is complete and ordered.
    Order { topics: Option<Vec<MessageId>> },
}

/// Telegram supplies no actor, service-message ID or per-change timestamp here.
/// The containing envelope retains the original update and peer context.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Change {
    pub peer: Peer,
    pub kind: Kind,
}
impl Change {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if !matches!(self.peer, Peer::User(id) | Peer::Channel(id) if id > 0) {
            return Err(ValidationError::ForumPins);
        }
        match &self.kind {
            Kind::Topic { topic, .. } if topic.0 <= 0 => Err(ValidationError::ForumPins),
            Kind::Order {
                topics: Some(topics),
            } => {
                if topics.len() > MAX_TOPICS {
                    return Err(ValidationError::ForumPins);
                }
                let mut seen = std::collections::BTreeSet::new();
                if topics
                    .iter()
                    .any(|topic| topic.0 <= 0 || !seen.insert(*topic))
                {
                    return Err(ValidationError::ForumPins);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}
