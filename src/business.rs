//! Business account identity, received lifecycle, and outbound controls.
//!
//! Connection IDs are scoped to the receiving bot and protocol. A connection's
//! creation date is not a revision: apply changes in Telegram delivery order.
//! Received permissions describe a snapshot, not proof of current server access.
use crate::model::{MessageId, Peer, UserId};
use serde::{Deserialize, Serialize};

pub mod control;
pub mod photo;

/// A connection and its expected owner, bound to the bot by the enclosing command.
/// Both identities are checked before dispatch; a connection ID alone is insufficient.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
    pub connection: Id,
    pub owner: UserId,
}
impl Account {
    pub fn validate(
        &self,
        protocol: crate::receipt::Protocol,
    ) -> Result<(), crate::transport::TransportError> {
        self.connection
            .validate()
            .map_err(|_| control::invalid("invalid business connection"))?;
        if self.owner.0 <= 0 || self.connection.protocol() != protocol {
            return Err(control::invalid("invalid business owner or protocol"));
        }
        Ok(())
    }
}

/// Resource bound for one received deletion batch, not a Telegram method limit.
pub const MAX_DELETED_MESSAGES: usize = 4096;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Id {
    Mtproto(String),
    BotApi(String),
}
impl Id {
    pub fn protocol(&self) -> crate::receipt::Protocol {
        match self {
            Self::Mtproto(_) => crate::receipt::Protocol::Native,
            Self::BotApi(_) => crate::receipt::Protocol::BotApi,
        }
    }
    pub fn as_str(&self) -> &str {
        match self {
            Self::Mtproto(id) | Self::BotApi(id) => id,
        }
    }
    pub fn validate(&self) -> Result<(), Error> {
        Self::validate_value(self.as_str())
    }

    pub(crate) fn validate_value(id: &str) -> Result<(), Error> {
        if id.is_empty() || id.len() > 4096 || id.chars().any(char::is_control) {
            return Err(Error::Identity);
        }
        Ok(())
    }
}
impl std::fmt::Debug for Id {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let protocol = match self {
            Self::Mtproto(_) => "Mtproto",
            Self::BotApi(_) => "BotApi",
        };
        f.debug_tuple(protocol).field(&"[redacted]").finish()
    }
}

/// The native received-message right and HTTP all-message right have different
/// documented meanings. Preserve them rather than claiming interchangeability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeletionRights {
    Mtproto { sent: bool, received: bool },
    BotApi { sent: bool, all: bool },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rights {
    pub reply: bool,
    pub read_messages: bool,
    pub delete: DeletionRights,
    pub edit_name: bool,
    pub edit_bio: bool,
    pub edit_profile_photo: bool,
    pub edit_username: bool,
    pub view_gifts_and_stars: bool,
    pub convert_gifts_to_stars: bool,
    pub change_gift_settings: bool,
    pub transfer_and_upgrade_gifts: bool,
    pub transfer_stars: bool,
    pub manage_stories: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConnectionDetails {
    /// DC required by invokeWithBusinessConnection; not the ordinary home DC.
    Mtproto { dc_id: i32 },
    /// Private chat with the connection's owner, not a managed recipient chat.
    /// Do not derive this value from the user ID.
    BotApi { user_chat_id: i64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Connection {
    pub id: Id,
    /// Connected account; not necessarily the actor of a connection change.
    pub user: UserId,
    pub created_at: u64,
    pub enabled: bool,
    /// Absence does not grant any right. An explicitly empty rights object is
    /// distinguishable from absence and has all its flags false.
    pub rights: Option<Rights>,
    pub details: ConnectionDetails,
}
impl Connection {
    pub fn validate(&self) -> Result<(), Error> {
        self.id.validate()?;
        if self.user.0 <= 0 || self.created_at == 0 {
            return Err(Error::Metadata);
        }
        match (&self.id, &self.details) {
            (Id::Mtproto(_), ConnectionDetails::Mtproto { dc_id })
                if *dc_id > 0 && self.created_at <= i32::MAX as u64 => {}
            (Id::BotApi(_), ConnectionDetails::BotApi { user_chat_id }) if *user_chat_id > 0 => {}
            _ => return Err(Error::Metadata),
        }
        if let Some(rights) = &self.rights
            && !matches!(
                (&self.id, rights.delete),
                (Id::Mtproto(_), DeletionRights::Mtproto { .. })
                    | (Id::BotApi(_), DeletionRights::BotApi { .. })
            )
        {
            return Err(Error::Protocol);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletedMessages {
    pub connection: Id,
    /// Original destination, retained even when a ScopeResolver reroutes events.
    pub peer: Peer,
    /// Original order and duplicates are preserved. No direction, author or topic
    /// is supplied by Telegram; none is inferred from the message IDs.
    pub messages: Vec<MessageId>,
}
impl DeletedMessages {
    pub fn validate(&self) -> Result<(), Error> {
        self.connection.validate()?;
        let (Peer::User(id) | Peer::Group(id) | Peer::Channel(id)) = self.peer;
        if id <= 0 || self.messages.iter().any(|id| id.0 <= 0) {
            return Err(Error::Identity);
        }
        if self.messages.len() > MAX_DELETED_MESSAGES {
            return Err(Error::Capacity);
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error("invalid business connection, peer or message identity")]
    Identity,
    #[error("invalid business connection metadata")]
    Metadata,
    #[error("business permission protocol does not match the connection")]
    Protocol,
    #[error("business deletion batch exceeds the resource bound")]
    Capacity,
}
