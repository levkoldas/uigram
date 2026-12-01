//! Received membership and join-request data, independent of transport crates.
//!
//! Native restrictions are prohibitions; HTTP permissions are allowances. Neither
//! is inferred from the other. These snapshots do not authorize outbound actions.
use crate::{
    event::{Envelope, Event, QueryId, RawFormat},
    model::{Peer, Target, UserId},
    receipt::Protocol,
};
use serde::{Deserialize, Serialize};

mod query;
pub use query::{JoinQuery, JoinQueryResponse, JoinQueryTransport};
mod join;
pub use join::{JoinDecision, JoinRequestTarget, JoinRequestTransport};
pub mod action;
pub mod invites;
pub mod join_batch;
mod member;
mod moderation;
mod roster;
pub use invites::{
    HttpInviteAction, HttpInviteAdmission, HttpInvitePolicy, INVITE_SUBSCRIPTION_PERIOD,
    InviteCommand, InviteLink, InviteOperation, InviteOutcome, InviteState, InviteTransport,
    MAX_INVITE_LINK_BYTES, MAX_INVITE_RESPONSE_BYTES, NativeInviteAction, NativeInviteChanges,
    NativeInviteCreate,
};
pub use member::{
    BasicVisibility, MAX_BASIC_MEMBERS, MAX_MEMBER_RESPONSE_BYTES, MemberQuery, MemberSnapshot,
    MemberState, MemberTransport,
};
pub use moderation::{
    HttpModeration, HttpPromotionRights, ModerationCommand, ModerationOperation,
    ModerationTransport, NativeModeration, PermissionMode,
};
#[cfg(feature = "telegram")]
pub(crate) use roster::validate_roster_members;
pub use roster::{
    MAX_PARTICIPANT_PAGE, MAX_PARTICIPANT_QUERY_BYTES, ParticipantFilter, RosterQuery,
    RosterSelection, RosterSnapshot, RosterState, RosterTransport,
};

/// Resource limit for received descriptive fields, not an outbound Telegram limit.
pub const MAX_METADATA_BYTES: usize = 16_384;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MembershipChange {
    /// Original chat, retained if an application changes the envelope's scope.
    pub chat: Peer,
    pub actor: UserId,
    pub user: UserId,
    pub date: u64,
    pub affects_bot: bool,
    pub transition: Transition,
    pub invite: Option<Invite>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Transition {
    /// Native private-chat block/unblock notification; Telegram supplies no old
    /// participant object. Do not synthesize one from the boolean.
    BotStopped { stopped: bool },
    /// Absence is preserved; it is not converted into a fabricated Left member.
    Basic {
        before: Option<BasicMember>,
        after: Option<BasicMember>,
    },
    Channel {
        before: Option<ChannelMember>,
        after: Option<ChannelMember>,
        via_chatlist: bool,
    },
    BotApi {
        before: HttpMember,
        after: HttpMember,
        via_join_request: Option<bool>,
        via_chat_folder_invite_link: Option<bool>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BasicMember {
    pub user: UserId,
    pub rank: Option<String>,
    pub role: BasicRole,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BasicRole {
    Creator,
    Member { inviter: UserId, date: u64 },
    Administrator { inviter: UserId, date: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelMember {
    pub peer: Peer,
    pub rank: Option<String>,
    pub role: ChannelRole,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChannelRole {
    Member {
        date: u64,
        subscription_until: Option<u64>,
    },
    SelfMember {
        via_request: bool,
        inviter: UserId,
        date: u64,
        subscription_until: Option<u64>,
    },
    Creator {
        rights: NativeAdministratorRights,
    },
    Administrator {
        can_edit: bool,
        is_self: bool,
        inviter: Option<UserId>,
        promoted_by: UserId,
        date: u64,
        rights: NativeAdministratorRights,
    },
    /// This constructor can describe a restricted member or a banned/left peer.
    /// Preserve `left` and all prohibitions rather than inferring an HTTP status.
    Banned {
        left: bool,
        kicked_by: UserId,
        date: u64,
        rights: NativeRestrictions,
    },
    Left,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeAdministratorRights {
    pub change_info: bool,
    pub post_messages: bool,
    pub edit_messages: bool,
    pub delete_messages: bool,
    pub ban_users: bool,
    pub invite_users: bool,
    pub pin_messages: bool,
    pub add_admins: bool,
    pub anonymous: bool,
    pub manage_call: bool,
    pub other: bool,
    pub manage_topics: bool,
    pub post_stories: bool,
    pub edit_stories: bool,
    pub delete_stories: bool,
    pub manage_direct_messages: bool,
    pub manage_ranks: bool,
    pub manage_linked_peers: bool,
    pub manage_welcome_messages: bool,
}

/// A true flag forbids the corresponding action. Zero `until_date` is retained.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeRestrictions {
    pub view_messages: bool,
    pub send_messages: bool,
    pub send_media: bool,
    pub send_stickers: bool,
    pub send_gifs: bool,
    pub send_games: bool,
    pub send_inline: bool,
    pub embed_links: bool,
    pub send_polls: bool,
    pub change_info: bool,
    pub invite_users: bool,
    pub pin_messages: bool,
    pub manage_topics: bool,
    pub send_photos: bool,
    pub send_videos: bool,
    pub send_roundvideos: bool,
    pub send_audios: bool,
    pub send_voices: bool,
    pub send_docs: bool,
    pub send_plain: bool,
    pub edit_rank: bool,
    pub send_reactions: bool,
    pub manage_linked_peers: bool,
    pub until_date: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpMember {
    pub user: UserId,
    pub status: HttpStatus,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpStatus {
    Owner {
        is_anonymous: bool,
        custom_title: Option<String>,
    },
    Administrator {
        can_be_edited: bool,
        rights: HttpAdministratorRights,
        custom_title: Option<String>,
    },
    Member {
        tag: Option<String>,
        until_date: Option<u64>,
    },
    Restricted {
        tag: Option<String>,
        is_member: bool,
        permissions: HttpPermissions,
        until_date: u64,
    },
    Left,
    Banned {
        until_date: u64,
    },
    /// A future HTTP status remains observable without inventing permissions.
    Unknown {
        name: String,
    },
}

/// Optional context-specific flags retain absence instead of inventing false.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpAdministratorRights {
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
    pub can_post_messages: Option<bool>,
    pub can_edit_messages: Option<bool>,
    pub can_pin_messages: Option<bool>,
    pub can_manage_topics: Option<bool>,
    pub can_manage_direct_messages: Option<bool>,
    pub can_manage_tags: Option<bool>,
}

/// Complete allowances, also used for outgoing replacements, never partial patches.
/// Default denies every permission; use explicit flags for the intended policy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpPermissions {
    pub can_send_messages: bool,
    pub can_send_audios: bool,
    pub can_send_documents: bool,
    pub can_send_photos: bool,
    pub can_send_videos: bool,
    pub can_send_video_notes: bool,
    pub can_send_voice_notes: bool,
    pub can_send_polls: bool,
    pub can_send_other_messages: bool,
    pub can_add_web_page_previews: bool,
    pub can_react_to_messages: bool,
    pub can_edit_tag: bool,
    pub can_change_info: bool,
    pub can_invite_users: bool,
    pub can_pin_messages: bool,
    pub can_manage_topics: bool,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Invite {
    /// Native public join requests have no private invite URL or creator.
    PublicJoinRequests,
    Mtproto(NativeInvite),
    BotApi(HttpInvite),
}
impl std::fmt::Debug for Invite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::PublicJoinRequests => "PublicJoinRequests",
            Self::Mtproto(_) => "MtprotoInvite([redacted])",
            Self::BotApi(_) => "BotApiInvite([redacted])",
        })
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeInvite {
    pub link: String,
    pub creator: UserId,
    pub date: u64,
    pub revoked: bool,
    pub permanent: bool,
    pub request_needed: bool,
    pub start_date: Option<u64>,
    pub expire_date: Option<u64>,
    pub usage_limit: Option<u32>,
    pub usage: Option<u32>,
    pub requested: Option<u32>,
    pub subscription_expired: Option<u32>,
    pub title: Option<String>,
    pub subscription: Option<SubscriptionPrice>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionPrice {
    pub period: u32,
    pub stars: u64,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpInvite {
    /// May contain Telegram's redacted suffix; do not validate as a usable URL.
    pub link: String,
    pub creator: UserId,
    pub creates_join_request: bool,
    pub is_primary: bool,
    pub is_revoked: bool,
    pub name: Option<String>,
    pub expire_date: Option<u64>,
    pub member_limit: Option<u32>,
    pub pending_join_request_count: Option<u32>,
    pub subscription_period: Option<u32>,
    pub subscription_price: Option<u64>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinRequest {
    pub chat: Peer,
    pub user: UserId,
    pub date: u64,
    pub bio: Option<String>,
    pub invite: Option<Invite>,
    pub details: JoinRequestDetails,
    pub query_id: Option<QueryId>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinRequestDetails {
    Mtproto,
    /// This temporary contact chat must not be derived from the requester's ID.
    BotApi {
        user_chat_id: i64,
    },
}
impl std::fmt::Debug for JoinRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JoinRequest")
            .field("chat", &self.chat)
            .field("user", &self.user)
            .field("date", &self.date)
            .field("has_query", &self.query_id.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("invalid administration event identity, protocol or metadata")]
pub struct Error;

fn user(value: UserId) -> Result<(), Error> {
    if value.0 > 0 { Ok(()) } else { Err(Error) }
}
fn text(value: &str) -> Result<(), Error> {
    if value.len() <= MAX_METADATA_BYTES {
        Ok(())
    } else {
        Err(Error)
    }
}
fn optional_text(value: &Option<String>) -> Result<(), Error> {
    value.as_deref().map(text).transpose().map(|_| ())
}

impl Invite {
    pub fn validate(&self) -> Result<(), Error> {
        match self {
            Self::PublicJoinRequests => Ok(()),
            Self::Mtproto(v) => validate_invite(&v.link, v.creator, &v.title),
            Self::BotApi(v) => validate_invite(&v.link, v.creator, &v.name),
        }
    }
}

fn validate_invite(link: &str, creator: UserId, name: &Option<String>) -> Result<(), Error> {
    optional_text(name)?;
    user(creator)?;
    text(link)?;
    if link.is_empty() || link.chars().any(char::is_control) {
        return Err(Error);
    }
    Ok(())
}

impl BasicMember {
    pub(crate) fn validate(&self, expected: UserId) -> Result<(), Error> {
        if self.user != expected || self.user.0 <= 0 {
            return Err(Error);
        }
        optional_text(&self.rank)?;
        match self.role {
            BasicRole::Creator => Ok(()),
            BasicRole::Member { inviter, .. } | BasicRole::Administrator { inviter, .. } => {
                user(inviter)
            }
        }
    }
}
impl ChannelMember {
    fn validate(&self, expected: UserId) -> Result<(), Error> {
        self.validate_peer(Peer::User(expected.0))
    }
    pub(crate) fn validate_peer(&self, expected: Peer) -> Result<(), Error> {
        if self.peer != expected || self.peer.bare_id() <= 0 {
            return Err(Error);
        }
        optional_text(&self.rank)?;
        match self.role {
            ChannelRole::SelfMember { inviter, .. } => user(inviter)?,
            ChannelRole::Administrator {
                inviter,
                promoted_by,
                ..
            } => {
                user(promoted_by)?;
                if let Some(inviter) = inviter {
                    user(inviter)?;
                }
            }
            ChannelRole::Banned { kicked_by, .. } => user(kicked_by)?,
            _ => {}
        }
        Ok(())
    }

    fn validate_lookup(&self, expected: Peer, bot: crate::model::BotId) -> Result<(), Error> {
        self.validate_peer(expected)?;
        let is_bot = self.peer == Peer::User(bot.0);
        match self.role {
            ChannelRole::SelfMember { .. } if !is_bot => Err(Error),
            ChannelRole::Administrator {
                is_self, inviter, ..
            } if !matches!(self.peer, Peer::User(_))
                || is_self != is_bot
                || is_self != inviter.is_some() =>
            {
                Err(Error)
            }
            ChannelRole::Member { .. } | ChannelRole::Creator { .. }
                if !matches!(self.peer, Peer::User(_)) =>
            {
                Err(Error)
            }
            _ => Ok(()),
        }
    }
}
impl HttpMember {
    fn validate(&self, expected: UserId) -> Result<(), Error> {
        if self.user != expected || self.user.0 <= 0 {
            return Err(Error);
        }
        match &self.status {
            HttpStatus::Owner { custom_title, .. }
            | HttpStatus::Administrator { custom_title, .. } => optional_text(custom_title),
            HttpStatus::Member { tag, .. } | HttpStatus::Restricted { tag, .. } => {
                optional_text(tag)
            }
            HttpStatus::Unknown { name } => {
                if name.is_empty() {
                    Err(Error)
                } else {
                    text(name)
                }
            }
            _ => Ok(()),
        }
    }
}
impl MembershipChange {
    pub fn validate(&self) -> Result<(), Error> {
        if self.chat.bare_id() <= 0 {
            return Err(Error);
        }
        user(self.actor)?;
        user(self.user)?;
        let native = match &self.transition {
            Transition::BotStopped { .. } => {
                if self.chat != Peer::User(self.actor.0)
                    || !self.affects_bot
                    || self.invite.is_some()
                {
                    return Err(Error);
                }
                true
            }
            Transition::Basic { before, after } => {
                if !matches!(self.chat, Peer::Group(_)) {
                    return Err(Error);
                }
                for v in before.iter().chain(after) {
                    v.validate(self.user)?;
                }
                true
            }
            Transition::Channel { before, after, .. } => {
                if !matches!(self.chat, Peer::Channel(_)) {
                    return Err(Error);
                }
                for v in before.iter().chain(after) {
                    v.validate(self.user)?;
                }
                true
            }
            Transition::BotApi { before, after, .. } => {
                before.validate(self.user)?;
                after.validate(self.user)?;
                false
            }
        };
        if let Some(invite) = &self.invite {
            if matches!(invite, Invite::BotApi(_)) == native {
                return Err(Error);
            }
            invite.validate()?;
        }
        Ok(())
    }
}
impl JoinRequest {
    fn from_envelope(envelope: &Envelope) -> Result<&Self, Error> {
        let Event::JoinRequest { request } = &envelope.event else {
            return Err(Error);
        };
        request.validate()?;
        envelope.validate_scope().map_err(|_| Error)?;
        if envelope.actor != Some(request.user)
            || !matches!(
                envelope.scope.target,
                Target::Chat {
                    peer,
                    thread: None,
                    business_connection: None,
                    direct_topic: None,
                    native_topic: None,
                } if peer == request.chat
            )
            || envelope.raw.as_ref().is_some_and(|raw| {
                !matches!(
                    (&raw.format, request.protocol()),
                    (RawFormat::BotApi, Protocol::BotApi)
                        | (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
                )
            })
        {
            return Err(Error);
        }
        Ok(request)
    }

    fn protocol(&self) -> Protocol {
        match self.details {
            JoinRequestDetails::Mtproto => Protocol::Native,
            JoinRequestDetails::BotApi { .. } => Protocol::BotApi,
        }
    }

    pub fn validate(&self) -> Result<(), Error> {
        if !matches!(self.chat, Peer::Group(id) | Peer::Channel(id) if id > 0) {
            return Err(Error);
        }
        user(self.user)?;
        optional_text(&self.bio)?;
        let native = self.protocol() == Protocol::Native;
        if let JoinRequestDetails::BotApi { user_chat_id } = self.details
            && (user_chat_id <= 0
                || self.chat.bot_api_id().is_none()
                || Peer::User(self.user.0).bot_api_id().is_none())
        {
            return Err(Error);
        }
        if let Some(invite) = &self.invite {
            if matches!(invite, Invite::BotApi(_)) == native {
                return Err(Error);
            }
            invite.validate()?;
        }
        if let Some(id) = &self.query_id {
            query_id(id, native)?;
        }
        Ok(())
    }
}

fn query_id(id: &QueryId, native: bool) -> Result<(), Error> {
    match (id, native) {
        (QueryId::Mtproto(_), true) => Ok(()),
        (QueryId::BotApi(id), false)
            if !id.is_empty() && id.len() <= 4096 && !id.chars().any(char::is_control) =>
        {
            Ok(())
        }
        _ => Err(Error),
    }
}
