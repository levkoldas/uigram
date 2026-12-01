//! Received reactions and explicit bot reaction operations.
pub use crate::receipt::Protocol;
use crate::{
    model::{BotId, MessageId, Peer, UserId},
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

mod snapshot;
pub use snapshot::{PaidReactor, Recent, Snapshot};

/// Resource limit for a received list, independent of the bot's sending limit.
pub const MAX_REACTIONS: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CustomEmojiId {
    Mtproto(i64),
    BotApi(String),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Reaction {
    Emoji(String),
    CustomEmoji(CustomEmojiId),
    Paid,
    /// Native received sentinel, not a request to clear reactions.
    Empty,
    /// Future HTTP type; its complete object remains in the raw envelope.
    Unknown(String),
}
impl Reaction {
    pub fn validate(&self, protocol: Protocol) -> Result<(), Error> {
        match self {
            Self::Emoji(value) => bounded(value, 256),
            Self::CustomEmoji(CustomEmojiId::Mtproto(id))
                if protocol == Protocol::Native && *id != 0 =>
            {
                Ok(())
            }
            Self::CustomEmoji(CustomEmojiId::BotApi(id)) if protocol == Protocol::BotApi => {
                bounded(id, 4096)
            }
            Self::Paid => Ok(()),
            Self::Empty if protocol == Protocol::Native => Ok(()),
            Self::Unknown(name) if protocol == Protocol::BotApi => bounded(name, 256),
            _ => Err(Error),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Actor {
    User(UserId),
    Chat(Peer),
}
impl Actor {
    pub fn user(self) -> Option<UserId> {
        match self {
            Self::User(id) => Some(id),
            Self::Chat(_) => None,
        }
    }
    pub fn peer(self) -> Peer {
        match self {
            Self::User(id) => Peer::User(id.0),
            Self::Chat(peer) => peer,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub protocol: Protocol,
    pub chat: Peer,
    pub message: MessageId,
    pub date: u64,
    /// HTTP may omit both actor fields. A chat actor is never made into a user.
    pub actor: Option<Actor>,
    /// Original order and duplicate entries are preserved.
    pub before: Vec<Reaction>,
    pub after: Vec<Reaction>,
}
impl Change {
    pub fn validate(&self) -> Result<(), Error> {
        identity(self.chat, self.message)?;
        if self.protocol == Protocol::Native && self.date > i32::MAX as u64 {
            return Err(Error);
        }
        if self.actor.is_some_and(|actor| actor.peer().bare_id() <= 0) {
            return Err(Error);
        }
        for values in [&self.before, &self.after] {
            validate_list(values, self.protocol)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Count {
    pub reaction: Reaction,
    pub total: u64,
    /// Native ordering of the receiver's choices, not a participant identity.
    pub chosen_order: Option<i32>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    pub protocol: Protocol,
    pub chat: Peer,
    pub message: MessageId,
    pub date: u64,
    pub reactions: Vec<Count>,
}
impl Counts {
    pub fn validate(&self) -> Result<(), Error> {
        identity(self.chat, self.message)?;
        if self.reactions.len() > MAX_REACTIONS {
            return Err(Error);
        }
        if self.protocol == Protocol::Native
            && (self.date > i32::MAX as u64
                || self.reactions.iter().any(|c| c.total > i32::MAX as u64))
        {
            return Err(Error);
        }
        for count in &self.reactions {
            count.reaction.validate(self.protocol)?;
            if self.protocol == Protocol::BotApi && count.chosen_order.is_some() {
                return Err(Error);
            }
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("invalid reaction identity, protocol, metadata or resource bound")]
pub struct Error;
fn bounded(value: &str, max: usize) -> Result<(), Error> {
    if value.is_empty() || value.len() > max || value.chars().any(char::is_control) {
        Err(Error)
    } else {
        Ok(())
    }
}
fn identity(chat: Peer, message: MessageId) -> Result<(), Error> {
    if chat.bare_id() <= 0 || message.0 <= 0 {
        Err(Error)
    } else {
        Ok(())
    }
}
fn validate_list(values: &[Reaction], protocol: Protocol) -> Result<(), Error> {
    if values.len() > MAX_REACTIONS {
        return Err(Error);
    }
    for reaction in values {
        reaction.validate(protocol)?;
    }
    Ok(())
}

/// The protocols expose different history removal scopes. They are not silently
/// substituted for each other, and selecting one explicitly opts into that scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HistoryRange {
    NativeAll,
    BotApiRecentUpTo10000,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Operation {
    /// An empty list clears the bot's selection. Bots may set at most one reaction.
    Set {
        message: MessageId,
        reactions: Vec<Reaction>,
        big: bool,
    },
    RemoveFromMessage {
        message: MessageId,
        participant: Peer,
    },
    RemoveFromHistory {
        participant: Peer,
        range: HistoryRange,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub bot: BotId,
    /// Ordinary chat identity. Business, inline and ephemeral message contexts
    /// cannot be passed as an ordinary render scope and silently discarded.
    pub chat: Peer,
    pub operation: Operation,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        let invalid =
            || TransportError::Invalid("invalid reaction command identity or protocol".into());
        if self.bot.0 <= 0 || self.bot != bot || self.chat.bare_id() <= 0 {
            return Err(invalid());
        }
        match &self.operation {
            Operation::Set {
                message, reactions, ..
            } => {
                identity(self.chat, *message).map_err(|_| invalid())?;
                if reactions.len() > 1 {
                    return Err(TransportError::Invalid(
                        "bots can set at most one reaction".into(),
                    ));
                }
                for reaction in reactions {
                    reaction.validate(protocol).map_err(|_| invalid())?;
                    if !matches!(reaction, Reaction::Emoji(_) | Reaction::CustomEmoji(_)) {
                        return Err(TransportError::Unsupported(
                            "bots can set only emoji or custom emoji reactions".into(),
                        ));
                    }
                }
            }
            Operation::RemoveFromMessage {
                message,
                participant,
            } => {
                identity(self.chat, *message).map_err(|_| invalid())?;
                self.moderation(*participant)?;
            }
            Operation::RemoveFromHistory { participant, range } => {
                self.moderation(*participant)?;
                if !matches!(
                    (protocol, range),
                    (Protocol::Native, HistoryRange::NativeAll)
                        | (Protocol::BotApi, HistoryRange::BotApiRecentUpTo10000)
                ) {
                    return Err(TransportError::Unsupported(
                        "reaction history removal range belongs to another protocol".into(),
                    ));
                }
            }
        }
        Ok(())
    }
    fn moderation(&self, participant: Peer) -> Result<(), TransportError> {
        if participant.bare_id() <= 0 || matches!(self.chat, Peer::User(_)) {
            return Err(TransportError::Invalid(
                "reaction moderation requires a group/channel and a valid participant".into(),
            ));
        }
        Ok(())
    }
}

/// One attempt. A successful RPC is an acknowledgement, not a durable snapshot
/// or a promise that another actor cannot immediately change the reaction again.
#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    async fn apply_reaction(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError>;
}
