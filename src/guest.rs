//! Guest replies post immediately; use the journal to preserve their outcomes.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::{
    engine::{Engine, EngineError},
    event::{Envelope, QueryId},
    inline::ResultItem,
    model::{BotId, Scope, Screen, Target, UserId},
    receipt::Protocol,
    store::State,
    transport::TransportError,
};

pub mod journal;
pub use journal::{Config, Error, Journal, Resolution, Snapshot, Status};

pub(crate) fn invalid(message: &str) -> TransportError {
    TransportError::Invalid(message.into())
}

/// Original guest context, including the actual query ID used on the wire.
/// The scope is routing context, not the wire destination or proof of authority.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Query {
    pub scope: Scope,
    pub id: QueryId,
    pub actor: Option<UserId>,
}
impl std::fmt::Debug for Query {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GuestQuery").finish_non_exhaustive()
    }
}
impl Query {
    pub fn from_envelope(envelope: &Envelope) -> Result<Self, TransportError> {
        let (id, _) = envelope
            .event
            .guest_query()
            .ok_or_else(|| invalid("event is not a guest query"))?;
        envelope
            .validate_scope()
            .map_err(|_| invalid("invalid guest event scope"))?;
        Ok(Self {
            scope: envelope.scope.clone(),
            id: id.clone(),
            actor: envelope.actor,
        })
    }

    pub fn protocol(&self) -> Protocol {
        match self.id {
            QueryId::Mtproto(_) => Protocol::Native,
            QueryId::BotApi(_) => Protocol::BotApi,
        }
    }

    pub fn validate(&self) -> Result<(), TransportError> {
        self.scope
            .validate()
            .map_err(|_| invalid("invalid guest scope"))?;
        validate_actor(self.actor)?;
        if !matches!(self.scope.target, Target::Guest { .. }) {
            return Err(invalid("guest reply requires a guest query target"));
        }
        if !self
            .scope
            .target
            .matches_guest_query(&self.id)
            .map_err(|_| invalid("invalid guest query ID"))?
        {
            return Err(invalid("guest target belongs to another query"));
        }
        Ok(())
    }
}

fn validate_actor(actor: Option<UserId>) -> Result<(), TransportError> {
    if actor.is_some_and(|actor| actor.0 <= 0) {
        return Err(invalid("invalid guest actor"));
    }
    Ok(())
}

/// Identity returned by Telegram for the message already posted as a guest.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sent {
    /// Adapter-qualified inline identity, ready for use with `Target::Inline`.
    pub inline_message_id: String,
}
impl std::fmt::Debug for Sent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SentGuestMessage").finish_non_exhaustive()
    }
}
impl Sent {
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.matches(Protocol::BotApi) || self.matches(Protocol::Native) {
            Ok(())
        } else {
            Err(Self::unusable())
        }
    }

    fn validate_for(&self, query: &Query) -> Result<(), TransportError> {
        if self.matches(query.protocol()) {
            Ok(())
        } else {
            Err(Self::unusable())
        }
    }

    fn matches(&self, protocol: Protocol) -> bool {
        protocol
            .inline_id_payload(&self.inline_message_id)
            .is_some()
    }

    fn unusable() -> TransportError {
        TransportError::Uncertain("guest answer lacks a usable posted identity".into())
    }
}

pub(crate) fn posting_error(error: TransportError) -> TransportError {
    match error {
        TransportError::NotModified => Sent::unusable(),
        other => other,
    }
}

#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn cancelled_before_dispatch() -> TransportError {
    TransportError::Retryable("guest answer cancelled before dispatch".into())
}

/// One attempt. Implementations must never retry an ambiguous answer; errors other
/// than Uncertain/NotModified must prove that this request did not post a message.
#[async_trait]
pub trait Transport: Send + Sync {
    fn bot(&self) -> BotId;
    /// Only answer queries issued by this protocol to this bot.
    fn protocol(&self) -> Protocol;
    async fn answer(
        &self,
        query: &Query,
        result: &ResultItem,
        cancel: &CancellationToken,
    ) -> Result<Sent, TransportError>;
}

/// Confirmed content and identity, suitable for non-overwriting inline adoption.
#[derive(Debug, Clone, PartialEq)]
pub struct Posted {
    pub query: Query,
    pub result: ResultItem,
    pub sent: Sent,
}
impl Posted {
    pub fn scope(&self) -> Result<Scope, TransportError> {
        self.query.validate()?;
        self.sent.validate_for(&self.query)?;
        Ok(Scope {
            bot: self.query.scope.bot,
            target: Target::Inline {
                id: self.sent.inline_message_id.clone(),
            },
            owner: self.query.scope.owner,
            viewport: self.query.scope.viewport.clone(),
        })
    }

    /// Registers the returned inline identity without sending another message.
    /// Existing managed state is never overwritten by repeated adoption.
    pub async fn initialize(
        &self,
        engine: &Engine,
        screen_id: impl Into<String>,
        cancel: &CancellationToken,
    ) -> Result<State, EngineError> {
        let scope = self.scope().map_err(EngineError::Transport)?;
        engine
            .initialize_inline(
                &scope,
                Screen::new(screen_id, [self.result.message.clone()]),
                cancel,
            )
            .await
    }
}
