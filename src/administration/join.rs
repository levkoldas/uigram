//! Administrative decisions for ordinary requests, separate from guard queries.
use super::{Error, JoinRequest};
use crate::{
    event::Envelope,
    model::{BotId, Peer, UserId},
    receipt::Protocol,
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinRequestTarget {
    pub bot: BotId,
    pub protocol: Protocol,
    pub chat: Peer,
    pub user: UserId,
}
impl JoinRequestTarget {
    /// Extract an ordinary join request from its matching chat scope.
    /// This does not authorize a decision.
    pub fn from_envelope(envelope: &Envelope) -> Result<Self, Error> {
        let request = JoinRequest::from_envelope(envelope)?;
        if request.query_id.is_some() {
            return Err(Error);
        }
        Ok(Self {
            bot: envelope.scope.bot,
            protocol: request.protocol(),
            chat: request.chat,
            user: request.user,
        })
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot.0 <= 0
            || self.bot != bot
            || self.protocol != protocol
            || self.user.0 <= 0
            || !matches!(self.chat,Peer::Group(id)|Peer::Channel(id) if id>0)
            || (protocol == Protocol::BotApi
                && (self.chat.bot_api_id().is_none()
                    || Peer::User(self.user.0).bot_api_id().is_none()))
        {
            return Err(TransportError::Invalid(
                "invalid ordinary join decision context".into(),
            ));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinDecision {
    Approve,
    Decline,
}

/// One attempt, with no automatic approval during event ingestion/replay.
#[async_trait::async_trait]
pub trait JoinRequestTransport: Send + Sync {
    async fn decide_join_request(
        &self,
        target: &JoinRequestTarget,
        decision: JoinDecision,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError>;
}
