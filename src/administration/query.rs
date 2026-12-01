//! Answers to guard-bot join queries, separate from ordinary approve/decline APIs.
use super::{Error, JoinRequest};
use crate::{
    event::{Envelope, QueryId},
    model::BotId,
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinQuery {
    pub bot: BotId,
    pub id: QueryId,
}
impl std::fmt::Debug for JoinQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JoinQuery")
            .field("bot", &self.bot)
            .finish_non_exhaustive()
    }
}
impl JoinQuery {
    /// Extract a guard query from its matching chat scope.
    /// This does not authorize a response.
    pub fn from_envelope(envelope: &Envelope) -> Result<Self, Error> {
        let request = JoinRequest::from_envelope(envelope)?;
        Ok(Self {
            bot: envelope.scope.bot,
            id: request.query_id.clone().ok_or(Error)?,
        })
    }
    pub fn validate(&self) -> Result<(), Error> {
        if self.bot.0 <= 0 {
            return Err(Error);
        }
        super::query_id(&self.id, matches!(self.id, QueryId::Mtproto(_)))
    }
    #[cfg(any(feature = "telegram", feature = "bot-api"))]
    pub(crate) fn check(&self, bot: BotId, native: bool) -> Result<(), TransportError> {
        self.validate()
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        if self.bot != bot || matches!(self.id, QueryId::Mtproto(_)) != native {
            return Err(TransportError::Invalid(
                "join query belongs to another bot or protocol".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinQueryResponse {
    Approve,
    Decline,
    Queue,
    /// Opens the Mini App; a later Approve/Decline/Queue response resolves it.
    WebApp {
        url: String,
    },
}
impl std::fmt::Debug for JoinQueryResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Approve => "Approve",
            Self::Decline => "Decline",
            Self::Queue => "Queue",
            Self::WebApp { .. } => "WebApp([redacted])",
        })
    }
}
impl JoinQueryResponse {
    pub fn validate(&self) -> Result<(), TransportError> {
        if let Self::WebApp { url } = self {
            crate::text::validate_url(url, &["https"])
                .map_err(|e| TransportError::Invalid(e.to_string()))?;
        }
        Ok(())
    }
}

/// Executes one response without automatic application-level retries. A lost
/// response or cancellation during dispatch is uncertain, not success. The caller
/// owns deadlines and policy: Telegram requires an initial response within ten
/// seconds, and a persisted old request may already have expired on the server.
#[async_trait::async_trait]
pub trait JoinQueryTransport: Send + Sync {
    async fn respond_to_join_query(
        &self,
        query: &JoinQuery,
        response: &JoinQueryResponse,
        cancel: &CancellationToken,
    ) -> Result<(), TransportError>;
}
