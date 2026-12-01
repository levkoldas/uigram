//! Chat migration and community service events with their original message context.

use crate::model::{MessageId, Peer, Target, UserId};
pub use crate::receipt::Protocol;
use serde::{Deserialize, Serialize};

pub mod handoff;

/// Resource bound for received names/titles, not a Telegram sending constraint.
pub const MAX_NAME_BYTES: usize = 16 * 1024;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceMessage {
    pub protocol: Protocol,
    /// Actual source conversation, retained even if application routing changes.
    pub target: Target,
    pub id: MessageId,
    /// No user actor is inferred from an absent sender or a destination ID.
    pub sender: Option<Peer>,
    pub date: u64,
    pub edited: bool,
    pub outgoing: bool,
}
impl std::fmt::Debug for ServiceMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceMessage")
            .field("protocol", &self.protocol)
            .field("id", &self.id)
            .field("sender", &self.sender)
            .field("date", &self.date)
            .field("edited", &self.edited)
            .field("outgoing", &self.outgoing)
            .finish_non_exhaustive()
    }
}
impl ServiceMessage {
    pub fn actor(&self) -> Option<UserId> {
        match self.sender {
            Some(Peer::User(id)) => Some(UserId(id)),
            _ => None,
        }
    }
    pub fn validate(&self) -> Result<(), Error> {
        let Target::Chat {
            peer,
            thread,
            business_connection,
            direct_topic,
            native_topic,
        } = &self.target
        else {
            return Err(Error);
        };
        if self.id.0 <= 0
            || peer.bare_id() <= 0
            || thread.is_some_and(|id| id.0 <= 0)
            || self.target.validate_topics().is_err()
            || self.sender.is_some_and(|p| p.bare_id() <= 0)
            || match self.protocol {
                Protocol::Native => direct_topic.is_some() || self.date > i32::MAX as u64,
                Protocol::BotApi => {
                    native_topic.is_some()
                        || peer.bot_api_id().is_none()
                        || self.sender.is_some_and(|p| p.bot_api_id().is_none())
                }
            }
        {
            return Err(Error);
        }
        if let Some(id) = business_connection {
            crate::business::Id::validate_value(id).map_err(|_| Error)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MigrationSide {
    /// Notice in the old basic group, naming the new supergroup.
    OldGroup,
    /// Notice in the new supergroup, naming the old basic group.
    NewSupergroup,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatMigration {
    pub origin: ServiceMessage,
    pub from: Peer,
    pub to: Peer,
    pub side: MigrationSide,
    /// Supplied only by the native notice in the new supergroup.
    pub previous_title: Option<String>,
}
impl std::fmt::Debug for ChatMigration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatMigration")
            .field("origin", &self.origin)
            .field("from", &self.from)
            .field("to", &self.to)
            .field("side", &self.side)
            .finish_non_exhaustive()
    }
}
impl ChatMigration {
    pub fn validate(&self) -> Result<(), Error> {
        self.origin.validate()?;
        let Target::Chat { peer, .. } = self.origin.target else {
            return Err(Error);
        };
        if !matches!(self.from, Peer::Group(id) if id > 0)
            || !matches!(self.to, Peer::Channel(id) if id > 0)
            || (self.origin.protocol == Protocol::BotApi
                && (self.from.bot_api_id().is_none() || self.to.bot_api_id().is_none()))
            || peer
                != match self.side {
                    MigrationSide::OldGroup => self.from,
                    MigrationSide::NewSupergroup => self.to,
                }
            || self.previous_title.as_ref().is_some_and(|name| {
                name.len() > MAX_NAME_BYTES
                    || self.origin.protocol != Protocol::Native
                    || self.side != MigrationSide::NewSupergroup
            })
        {
            return Err(Error);
        }
        Ok(())
    }
}

/// Communities are not ordinary message destinations or peer access credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CommunityId {
    Mtproto(i64),
    BotApi(i64),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Community {
    pub id: CommunityId,
    /// HTTP provides a name; native service actions provide only an ID.
    pub name: Option<String>,
}
impl std::fmt::Debug for Community {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Community")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}
impl Community {
    pub fn validate(&self, protocol: Protocol) -> Result<(), Error> {
        match (protocol, self.id, &self.name) {
            (Protocol::Native, CommunityId::Mtproto(id), None) if id > 0 => Ok(()),
            (Protocol::BotApi, CommunityId::BotApi(id), Some(name))
                if id > 0 && name.len() <= MAX_NAME_BYTES =>
            {
                Ok(())
            }
            _ => Err(Error),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CommunityAction {
    Linked {
        community: Community,
    },
    /// Neither protocol identifies the previous community in this service action.
    Unlinked,
    /// A user joined a chat via a community; this is not a link configuration change.
    JoinedByUser {
        community: Community,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommunityChange {
    pub origin: ServiceMessage,
    pub action: CommunityAction,
}
impl CommunityChange {
    pub fn validate(&self) -> Result<(), Error> {
        self.origin.validate()?;
        match &self.action {
            CommunityAction::Linked { community } | CommunityAction::JoinedByUser { community } => {
                community.validate(self.origin.protocol)
            }
            CommunityAction::Unlinked => Ok(()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid chat lifecycle event")]
pub struct Error;
