//! Topic identities used to address chat messages and callbacks.

use super::{Peer, Target, UserId, ValidationError};

/// Direct-message topics have different identities on the two transports.
/// Native monoforum topics identify a user; HTTP topic IDs are opaque integers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DirectTopic {
    Native(UserId),
    BotApi(i64),
}

impl Target {
    /// Address the linked direct-messages chat, not its parent broadcast channel.
    /// Telegram verifies the peer's monoforum status and the bot's rights.
    pub fn direct_messages(channel: i64, topic: DirectTopic) -> Result<Self, ValidationError> {
        let (native_topic, direct_topic) = match topic {
            DirectTopic::Native(user) => (Some(user), None),
            DirectTopic::BotApi(id) => (None, Some(id)),
        };
        let target = Self::Chat {
            peer: Peer::Channel(channel),
            thread: None,
            business_connection: None,
            direct_topic,
            native_topic,
        };
        target.validate_topics()?;
        Ok(target)
    }

    pub fn native_topic(&self) -> Option<UserId> {
        match self {
            Self::Chat { native_topic, .. } => *native_topic,
            _ => None,
        }
    }

    pub(crate) fn validate_topics(&self) -> Result<(), ValidationError> {
        let Self::Chat {
            peer,
            direct_topic,
            native_topic,
            ..
        } = self
        else {
            return Ok(());
        };
        validate_chat_topics(*peer, *direct_topic, *native_topic)
    }
}

pub(super) fn validate_chat_topics(
    peer: Peer,
    direct_topic: Option<i64>,
    native_topic: Option<UserId>,
) -> Result<(), ValidationError> {
    if native_topic.is_some() && direct_topic.is_some() {
        return Err(ValidationError::Reply(
            "native and HTTP direct-message topics cannot be combined",
        ));
    }
    if (native_topic.is_some() || direct_topic.is_some())
        && !matches!(peer, Peer::Channel(id) if id > 0)
    {
        return Err(ValidationError::Reply(
            "direct-message topics require a channel peer",
        ));
    }
    if native_topic.is_some_and(|u| u.0 <= 0) || direct_topic.is_some_and(|id| id <= 0) {
        return Err(ValidationError::InvalidId);
    }
    Ok(())
}
