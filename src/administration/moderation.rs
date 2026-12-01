//! Explicit, protocol-specific permission replacements and moderation actions.
use super::{HttpPermissions, NativeAdministratorRights, NativeRestrictions};
use crate::{
    model::{BotId, Peer, UserId},
    receipt::Protocol,
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModerationCommand {
    pub bot: BotId,
    pub chat: Peer,
    pub operation: ModerationOperation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModerationOperation {
    Mtproto(NativeModeration),
    BotApi(HttpModeration),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum NativeModeration {
    /// Replace prohibitions. `view_messages` bans; an empty bitmap lifts them.
    SetRestrictions {
        participant: Peer,
        rights: NativeRestrictions,
    },
    /// Replace admin rights. None leaves rank unchanged; Some("") clears it.
    SetAdministrator {
        user: UserId,
        rights: NativeAdministratorRights,
        rank: Option<String>,
    },
    /// Basic groups only. History removal is an explicit caller choice.
    RemoveBasicMember {
        user: UserId,
        revoke_history: bool,
    },
    SetDefaultRestrictions {
        rights: NativeRestrictions,
    },
    /// Group member tag; an empty string clears it.
    SetRank {
        participant: Peer,
        rank: String,
    },
}
impl NativeModeration {
    pub fn participant(&self) -> Option<Peer> {
        match self {
            Self::SetRestrictions { participant, .. } | Self::SetRank { participant, .. } => {
                Some(*participant)
            }
            Self::SetAdministrator { user, .. } | Self::RemoveBasicMember { user, .. } => {
                Some(Peer::User(user.0))
            }
            Self::SetDefaultRestrictions { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpModeration {
    /// Channel/supergroup bans require revoke_messages=true: Telegram always deletes.
    Ban {
        user: UserId,
        until_date: Option<u64>,
        revoke_messages: bool,
    },
    /// False also removes an existing member; true only affects banned users.
    Unban {
        user: UserId,
        only_if_banned: bool,
    },
    Restrict {
        user: UserId,
        permissions: HttpPermissions,
        mode: PermissionMode,
        until_date: Option<u64>,
    },
    Promote {
        user: UserId,
        rights: HttpPromotionRights,
    },
    SetAdministratorTitle {
        user: UserId,
        title: String,
    },
    SetMemberTag {
        user: UserId,
        tag: String,
    },
    /// The sender must be a channel. This also prevents its owner sending as other channels.
    BanSenderChat {
        sender: Peer,
    },
    UnbanSenderChat {
        sender: Peer,
    },
    SetDefaultPermissions {
        permissions: HttpPermissions,
        mode: PermissionMode,
    },
}

/// Explicitly select Telegram's independent flags or its documented implications.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PermissionMode {
    Independent,
    Implied,
}

/// Complete outgoing promotion state. All false demotes. No optional flags:
/// notably, omitting can_restrict_members may grant it on channel promotions.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpPromotionRights {
    pub is_anonymous: bool,
    pub can_manage_chat: bool,
    pub can_delete_messages: bool,
    pub can_manage_video_chats: bool,
    pub can_restrict_members: bool,
    pub can_promote_members: bool,
    pub can_change_info: bool,
    pub can_invite_users: bool,
    pub can_post_stories: bool,
    pub can_edit_stories: bool,
    pub can_delete_stories: bool,
    pub can_send_welcome_messages: bool,
    pub can_post_messages: bool,
    pub can_edit_messages: bool,
    pub can_pin_messages: bool,
    pub can_manage_topics: bool,
    pub can_manage_direct_messages: bool,
    pub can_manage_tags: bool,
}

fn invalid() -> TransportError {
    TransportError::Invalid("invalid moderation command context, scope, or fields".into())
}
fn valid_peer(peer: Peer) -> bool {
    matches!(peer, Peer::User(id) | Peer::Group(id) | Peer::Channel(id) if id > 0)
}
fn valid_rank(rank: &str) -> bool {
    // Emoji eligibility remains authoritative on Telegram; do not guess Unicode ranges.
    rank.len() <= 64 && rank.chars().count() <= 16 && !rank.chars().any(char::is_control)
}
fn valid_date(date: u64) -> bool {
    date <= i32::MAX as u64
}

impl ModerationCommand {
    pub fn protocol(&self) -> Protocol {
        match self.operation {
            ModerationOperation::Mtproto(_) => Protocol::Native,
            ModerationOperation::BotApi(_) => Protocol::BotApi,
        }
    }
    /// Checks wire-representable scope. Telegram checks authority, member state,
    /// emoji eligibility, and supergroup versus broadcast-channel restrictions.
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot.0 <= 0
            || self.bot != bot
            || self.protocol() != protocol
            || !matches!(self.chat, Peer::Group(id) | Peer::Channel(id) if id > 0)
            || (protocol == Protocol::BotApi && self.chat.bot_api_id().is_none())
        {
            return Err(invalid());
        }
        let channel = matches!(self.chat, Peer::Channel(_));
        let http_user = |user: &UserId| Peer::User(user.0).bot_api_id().is_some();
        let valid = match &self.operation {
            ModerationOperation::Mtproto(operation) => {
                if operation
                    .participant()
                    .is_some_and(|peer| !valid_peer(peer))
                {
                    return Err(invalid());
                }
                match operation {
                    NativeModeration::SetRestrictions { rights, .. } => {
                        channel && valid_date(rights.until_date)
                    }
                    NativeModeration::SetAdministrator { rank, .. } => {
                        channel && rank.as_deref().is_none_or(valid_rank)
                    }
                    NativeModeration::RemoveBasicMember { .. } => !channel,
                    NativeModeration::SetDefaultRestrictions { rights } => {
                        valid_date(rights.until_date)
                    }
                    NativeModeration::SetRank { participant, rank } => {
                        valid_rank(rank) && (channel || matches!(participant, Peer::User(_)))
                    }
                }
            }
            ModerationOperation::BotApi(operation) => match operation {
                HttpModeration::Ban {
                    user,
                    until_date,
                    revoke_messages,
                } => {
                    http_user(user)
                        && until_date.is_none_or(valid_date)
                        && (channel && *revoke_messages || !channel && until_date.is_none())
                }
                HttpModeration::Unban { user, .. } | HttpModeration::Promote { user, .. } => {
                    channel && http_user(user)
                }
                HttpModeration::Restrict {
                    user, until_date, ..
                } => channel && http_user(user) && until_date.is_none_or(valid_date),
                HttpModeration::SetAdministratorTitle { user, title } => {
                    channel && http_user(user) && valid_rank(title)
                }
                HttpModeration::SetMemberTag { user, tag } => http_user(user) && valid_rank(tag),
                HttpModeration::BanSenderChat { sender }
                | HttpModeration::UnbanSenderChat { sender } => {
                    channel && matches!(sender, Peer::Channel(_)) && sender.bot_api_id().is_some()
                }
                HttpModeration::SetDefaultPermissions { .. } => true,
            },
        };
        if valid { Ok(()) } else { Err(invalid()) }
    }
}

/// One mutation attempt, without read/modify/write emulation or automatic retry.
#[async_trait::async_trait]
pub trait ModerationTransport: Send + Sync {
    async fn moderate(
        &self,
        command: &ModerationCommand,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError>;
}
