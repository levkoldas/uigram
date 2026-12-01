use super::{Id, Update};
use crate::{
    event::{Envelope, Event, RawFormat},
    model::{MessageId, Scope, Target},
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

/// A poll/message pairing learned from Telegram. Scope retains business routing.
/// Constructing this manually asserts the pairing; it does not grant edit rights.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Handle {
    pub scope: Scope,
    pub message: MessageId,
    pub id: Id,
}
impl Handle {
    /// Construct from durable renderer state, including after process restart.
    /// Legacy/manual confirmations without poll metadata return None.
    pub fn from_observed(scope: &Scope, observed: &crate::model::ObservedMessage) -> Option<Self> {
        if !matches!(observed.message.content, crate::model::Content::Poll(_)) {
            return None;
        }
        let crate::model::RemoteMessage::Chat(message) = observed.remote else {
            return None;
        };
        let handle = Self {
            scope: scope.clone(),
            message,
            id: observed.poll.clone()?,
        };
        handle.validate().ok()?;
        Some(handle)
    }
    /// Requires the envelope to still address the original poll message.
    /// Changing the viewport or owner does not change the message route.
    pub fn from_envelope(envelope: &Envelope) -> Option<Self> {
        let Event::PollMessage { id, poll, .. } = &envelope.event else {
            return None;
        };
        let origin = poll.origin.as_ref()?;
        if origin.message != *id
            || origin.target != envelope.scope.target
            || envelope.raw.as_ref().is_some_and(|raw| {
                !matches!(
                    (&raw.format, &poll.id),
                    (RawFormat::Mtproto { .. }, Id::Mtproto(_))
                        | (RawFormat::BotApi, Id::BotApi(_))
                )
            })
        {
            return None;
        }
        let handle = Self {
            scope: envelope.scope.clone(),
            message: *id,
            id: poll.id.clone(),
        };
        handle.validate().ok()?;
        Some(handle)
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        self.scope
            .validate()
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        self.id
            .validate()
            .map_err(|e| TransportError::Invalid(e.to_string()))?;
        if self.message.0 <= 0
            || !matches!(
                self.scope.target,
                Target::Chat {
                    direct_topic: None,
                    native_topic: None,
                    ..
                }
            )
        {
            return Err(TransportError::Invalid(
                "poll handle requires an ordinary chat or forum message".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Stopped {
    Updated(Box<Update>),
    /// Telegram reported this monotonic operation was already complete. No fresh
    /// result counts are implied, and the existing keyboard is left untouched.
    AlreadyClosed,
}

/// One request attempt, using the adapter's ordinary limits and error types.
/// A stop changes only closed state and preserves markup. It is safe to retry a
/// timeout/uncertain stop for the same authoritative handle: polls cannot reopen.
/// Use durable jobs for scheduling/retry and persist the handle. This trait does
/// not schedule retries or journal progress; callers choose an overall deadline.
#[async_trait::async_trait]
pub trait Controls: Send + Sync {
    async fn stop_poll(
        &self,
        handle: &Handle,
        cancel: &CancellationToken,
    ) -> Result<Stopped, TransportError>;
}
