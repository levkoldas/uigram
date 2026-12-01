//! Narrow rendering contract. Telegram domain APIs are separate from this trait.

use async_trait::async_trait;
use thiserror::Error;

use crate::{model::*, plan::*, store::OperationId};

/// An RPC/HTTP result, not an incoming update. Keep its complete wire payload for
/// protocol-specific decoding; Debug omits private response data.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RawResponse {
    pub format: crate::event::RawFormat,
    #[serde(with = "crate::codec::blob")]
    pub bytes: bytes::Bytes,
}
impl std::fmt::Debug for RawResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawResponse")
            .field("format", &self.format)
            .field("bytes", &self.bytes.len())
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capabilities {
    /// True only when replaying the same operation ID cannot create a second send.
    pub replay_safe_sends: bool,
}

#[derive(Debug, Clone, Error, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TransportError {
    /// Definite HTTP rejection. Pending operations and old message IDs must not
    /// be blindly retargeted to this peer; the application owns scope handoff.
    #[error("chat migrated to {to:?}; explicit scope handoff is required")]
    ChatMigrated { to: Peer },
    /// The deadline is captured at the response, not at a later retry layer.
    #[error("Telegram requested a flood wait until epoch millisecond {}", .0.as_millis())]
    FloodWait(crate::rate::Deadline),
    /// Definite local non-dispatch until this admission deadline. Never
    /// publish this as a bot-wide Telegram cooldown.
    #[error("outbound quota cannot admit before epoch millisecond {}", .0.as_millis())]
    QuotaWait(crate::rate::Deadline),
    /// Definite native FORM_EXPIRED rejection of a payment-form submission.
    /// This is not inferred from age, cancellation or a missing response.
    #[error("Telegram rejected the expired payment form")]
    PaymentFormExpired,
    #[error("message no longer exists")]
    NotFound,
    #[error("message content was unchanged")]
    NotModified,
    #[error("operation is forbidden: {0}")]
    Forbidden(String),
    #[error("unsupported capability: {0}")]
    Unsupported(String),
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("request was not accepted and can be retried: {0}")]
    Retryable(String),
    #[error("request outcome is unknown: {0}")]
    Uncertain(String),
}

/// An incoming render screen. Read-only preparation preserves validation;
/// requesting a mutable borrow makes the engine validate the result again.
pub struct ScreenPreparation<'a> {
    screen: &'a mut Screen,
    edited: bool,
}

impl<'a> ScreenPreparation<'a> {
    pub(crate) fn new(screen: &'a mut Screen) -> Self {
        Self {
            screen,
            edited: false,
        }
    }

    pub fn screen(&self) -> &Screen {
        self.screen
    }

    /// Edit the screen before planning and journaling.
    pub fn edit(&mut self) -> &mut Screen {
        self.edited = true;
        self.screen
    }

    pub(crate) fn was_edited(&self) -> bool {
        self.edited
    }

    /// Run a wrapped adapter, tracking its edits separately from the outer adapter's.
    #[cfg(feature = "assets")]
    pub(crate) async fn prepare_nested(
        &mut self,
        scope: &Scope,
        transport: &dyn Transport,
    ) -> Result<bool, TransportError> {
        let mut nested = ScreenPreparation::new(self.screen);
        let result = transport.prepare(scope, &mut nested).await;
        let edited = nested.edited;
        self.edited |= edited;
        result.map(|()| edited)
    }
}

#[async_trait]
pub trait Transport: Send + Sync + 'static {
    fn capabilities(&self) -> Capabilities;
    /// Adapters opting into reusable upload receipts identify their credential family.
    fn media_protocol(&self) -> Option<crate::receipt::Protocol> {
        None
    }
    /// True only after a definite cached-media rejection, never an ambiguous send.
    fn is_reuse_rejection(&self, _error: &TransportError) -> bool {
        false
    }
    async fn send_with_receipt(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
    ) -> Result<crate::receipt::SendReceipt, TransportError> {
        Ok(crate::receipt::SendReceipt {
            widget: None,
            poll: None,
            remote: self.send(scope, operation, message).await?,
            media: Vec::new(),
        })
    }
    async fn edit_with_receipt(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
        message: &Message,
        kind: EditKind,
    ) -> Result<Vec<crate::receipt::MediaReceipt>, TransportError> {
        self.edit(scope, remote, message, kind).await?;
        Ok(Vec::new())
    }
    /// Resolve mutable local inputs before planning and committing intent.
    /// The default rejects local paths; wrap the adapter in `assets::AssetTransport`
    /// to snapshot them. Bytes and explicit server-fetched URLs retain their semantics.
    /// Existing desired and historical screens are already prepared; the
    /// engine only calls this on an explicit incoming screen.
    async fn prepare(
        &self,
        _scope: &Scope,
        input: &mut ScreenPreparation<'_>,
    ) -> Result<(), TransportError> {
        reject_local_files(
            input
                .screen()
                .messages
                .iter()
                .flat_map(|m| m.content.media_items()),
        )
    }
    /// Validate the full executable batch, then complete any I/O checks before
    /// a destructive request. Overrides must include adapter capability checks.
    /// The engine does not call `validate` separately for a nonempty plan.
    async fn preflight(
        &self,
        scope: &Scope,
        actions: ActionBatch<'_>,
    ) -> Result<(), TransportError> {
        self.validate(scope, actions)
    }
    /// Check every executable action before destructive operations. Unsupported
    /// fields must be rejected here, not discarded by the request builder.
    /// For caption/keyboard edits and local adoptions, media sources describe
    /// existing content and are not inputs to be materialized or uploaded.
    fn validate(&self, scope: &Scope, actions: ActionBatch<'_>) -> Result<(), TransportError>;
    async fn send(
        &self,
        scope: &Scope,
        operation: OperationId,
        message: &Message,
    ) -> Result<RemoteMessage, TransportError>;
    /// A caption or keyboard edit does not read the existing media sources.
    async fn edit(
        &self,
        scope: &Scope,
        remote: &RemoteMessage,
        message: &Message,
        kind: EditKind,
    ) -> Result<(), TransportError>;
    async fn delete(&self, scope: &Scope, remote: &RemoteMessage) -> Result<(), TransportError>;
}

pub(crate) fn reject_local_files<'a>(
    media: impl Iterator<Item = &'a Media>,
) -> Result<(), TransportError> {
    for item in media {
        if item
            .sources()
            .any(|source| matches!(source, MediaSource::File(_)))
        {
            return Err(TransportError::Invalid(
                "durable local media requires assets::AssetTransport".into(),
            ));
        }
    }
    Ok(())
}
