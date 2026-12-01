//! Member lookups preserve incomplete visibility instead of inventing absence.
use super::{BasicMember, ChannelMember, Error, HttpMember};
use crate::{
    event::RawFormat,
    model::{BotId, Peer, UserId},
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub const MAX_MEMBER_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
/// Local resource bound, not Telegram's basic-group membership limit.
pub const MAX_BASIC_MEMBERS: usize = 10_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberQuery {
    pub bot: BotId,
    pub chat: Peer,
    /// Native channels also permit looking up chat participants. HTTP and native
    /// basic groups expose user membership only.
    pub participant: Peer,
}
impl MemberQuery {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot.0 <= 0
            || self.bot != bot
            || self.chat.bare_id() <= 0
            || self.participant.bare_id() <= 0
            || (protocol == Protocol::BotApi
                && (self.chat.bot_api_id().is_none() || self.participant.bot_api_id().is_none()))
        {
            return Err(TransportError::Invalid(
                "invalid member lookup identity".into(),
            ));
        }
        if protocol == Protocol::Native && matches!(self.chat, Peer::User(_)) {
            return Err(TransportError::Unsupported(
                "native member lookup requires a group or channel".into(),
            ));
        }
        if (protocol == Protocol::BotApi || matches!(self.chat, Peer::Group(_)))
            && !matches!(self.participant, Peer::User(_))
        {
            return Err(TransportError::Unsupported(
                "this member lookup accepts only user participants".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BasicVisibility {
    /// Telegram returned its complete basic-group participant list.
    Complete { version: i32 },
    /// Telegram withheld the list, possibly supplying only our own participant.
    SelfOnly,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MemberState {
    MtprotoBasic {
        /// None means absent from a complete list, or unknown under SelfOnly.
        member: Option<BasicMember>,
        visibility: BasicVisibility,
    },
    MtprotoChannel {
        member: ChannelMember,
    },
    BotApi {
        member: HttpMember,
    },
}
impl MemberState {
    pub fn protocol(&self) -> Protocol {
        match self {
            Self::BotApi { .. } => Protocol::BotApi,
            _ => Protocol::Native,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberSnapshot {
    /// The exact lookup; never a manufactured membership-change event.
    pub query: MemberQuery,
    pub state: MemberState,
    /// Complete native response (with peers) or exact HTTP envelope bytes.
    pub raw: RawResponse,
}
impl MemberSnapshot {
    pub fn validate(&self) -> Result<(), Error> {
        self.query
            .validate(self.query.bot, self.state.protocol())
            .map_err(|_| Error)?;
        if self.raw.bytes.is_empty()
            || self.raw.bytes.len() > MAX_MEMBER_RESPONSE_BYTES
            || !matches!(
                (&self.raw.format, self.state.protocol()),
                (RawFormat::BotApi, Protocol::BotApi)
                    | (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
            )
        {
            return Err(Error);
        }
        match &self.state {
            MemberState::MtprotoBasic { member, visibility } => {
                let Peer::User(id) = self.query.participant else {
                    return Err(Error);
                };
                if !matches!(self.query.chat, Peer::Group(_)) {
                    return Err(Error);
                }
                match visibility {
                    BasicVisibility::Complete { version } if *version < 0 => return Err(Error),
                    BasicVisibility::SelfOnly if member.is_some() && id != self.query.bot.0 => {
                        return Err(Error);
                    }
                    _ => {}
                }
                if let Some(member) = member {
                    member.validate(UserId(id))?;
                }
            }
            MemberState::MtprotoChannel { member } => {
                if !matches!(self.query.chat, Peer::Channel(_)) {
                    return Err(Error);
                }
                member.validate_lookup(self.query.participant, self.query.bot)?;
            }
            MemberState::BotApi { member } => {
                let Peer::User(id) = self.query.participant else {
                    return Err(Error);
                };
                member.validate(UserId(id))?;
            }
        }
        Ok(())
    }
}

/// One uncached read. Cancellation and lost responses are retryable read failures,
/// never evidence that the participant is absent. Callers own retry policy.
#[async_trait::async_trait]
pub trait MemberTransport: Send + Sync {
    async fn get_member(
        &self,
        query: &MemberQuery,
        cancel: &CancellationToken,
    ) -> Result<MemberSnapshot, TransportError>;
}
