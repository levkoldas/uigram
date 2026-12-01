//! Durable prepared-message creation. A confirmed token is not a posted message.
use super::{Prepare, Prepared, invalid};
use crate::{
    model::BotId, operation, receipt::Protocol, store::OperationId, time::Clock,
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;

/// Immutable RPC intent. Reuse this ID for recovery; use a new ID to renew a token.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub protocol: Protocol,
    pub request: Prepare,
}
impl PartialEq for Command {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
            || (self.id == other.id
                && self.protocol == other.protocol
                && self.request == other.request
                // Model equality alone can equate distinct wire result IDs.
                && matches!(
                    (
                        super::catalog::prepared_digest(&self.request, self.protocol),
                        super::catalog::prepared_digest(&other.request, other.protocol),
                    ),
                    (Ok(left), Ok(right)) if left == right
                ))
    }
}
impl std::fmt::Debug for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrepareInlineMessage")
            .field("id", &self.id)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}
impl Command {
    /// Validate immutable intent without consulting the current dispatch clock.
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0 || self.request.bot != bot || self.protocol != protocol || self.id.0.is_nil()
        {
            return Err(invalid(
                "invalid prepared-message bot, protocol or operation ID",
            ));
        }
        self.request.validate_catalog_definition()?;
        self.request.result.validate_widget_protocol(protocol)
    }
    /// Catalog identity of the original content and its personal audience.
    pub fn result_id(&self) -> Result<String, TransportError> {
        self.validate(self.request.bot, self.protocol)?;
        self.validated_result_id()
    }

    fn validated_result_id(&self) -> Result<String, TransportError> {
        let digest = super::catalog::prepared_digest(&self.request, self.protocol)
            .map_err(|_| invalid("prepared result exceeds catalog identity bounds"))?;
        Ok(crate::codec::prefixed_hex("", &digest))
    }
    pub fn wire_request(&self) -> Result<Prepare, TransportError> {
        Ok(self.request_with_result_id(self.result_id()?))
    }

    fn request_with_result_id(&self, id: String) -> Prepare {
        let mut request = self.request.clone();
        request.result.id = id;
        request
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "inline-prepared:";
    const VIEWPORT: &'static str = "inline-prepared";
    const RECEIPT_OVERHEAD: usize = 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.request.bot
    }
    fn protocol(&self) -> Protocol {
        self.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.request.result.validate_dates_at(now)
    }
}

/// The saved token and server expiry, tied to the exact preparation command.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub command: Command,
    pub prepared: Prepared,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.request.bot, self.command.protocol)
            .map_err(|_| {
                TransportError::Uncertain("invalid prepared-message receipt intent".into())
            })?;
        self.prepared.validate()
    }
}
impl operation::Outcome for Outcome {
    type Command = Command;
    fn command(&self) -> &Command {
        &self.command
    }
    fn validate(&self) -> Result<(), TransportError> {
        self.validate()
    }
    fn complete(&self) -> bool {
        true
    }
    fn has_deliveries(&self) -> bool {
        true
    } // A remote token was created, not a chat message.
    fn preserves(&self, previous: &Self) -> bool {
        self == previous
    }
}

/// Direct journal execution retains receipts; Catalog::prepare also registers
/// selection evidence before dispatch and before exposing the resulting token.
#[async_trait::async_trait]
impl<T: super::Transport + ?Sized> operation::Transport<Command> for T {
    fn bot(&self) -> BotId {
        super::Transport::bot(self)
    }
    fn protocol(&self) -> Protocol {
        super::Transport::protocol(self)
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        command.validate(
            super::Transport::bot(self),
            super::Transport::protocol(self),
        )?;
        execute_wire(
            self,
            command,
            command.validated_result_id()?,
            cancel,
            || Ok(()),
        )
        .await
    }
}

async fn execute_wire(
    transport: &(impl super::Transport + ?Sized),
    command: &Command,
    id: String,
    cancel: &CancellationToken,
    check_reservation: impl FnOnce() -> Result<(), TransportError>,
) -> Result<Outcome, TransportError> {
    command
        .request
        .result
        .validate_dates_at(crate::text::unix_now())?;
    if cancel.is_cancelled() {
        return Err(TransportError::Retryable(
            "prepared message cancelled before dispatch".into(),
        ));
    }
    let request = command.request_with_result_id(id);
    check_reservation()?;
    let prepared = transport.prepare(&request, cancel).await?;
    prepared.validate()?;
    Ok(Outcome {
        command: command.clone(),
        prepared,
    })
}

pub(super) struct Dispatch<'a> {
    pub inner: &'a dyn super::Transport,
    pub clock: &'a Clock,
    pub wire_id: &'a str,
    pub registered_until: u64,
    pub completion_seconds: u64,
}
#[async_trait::async_trait]
impl operation::Transport<Command> for Dispatch<'_> {
    fn bot(&self) -> BotId {
        self.inner.bot()
    }
    fn protocol(&self) -> Protocol {
        self.inner.protocol()
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        // The journal has validated and claimed this command. Use the exact
        // identity already registered by the catalog, rather than validating
        // and hashing the same immutable definition again at dispatch.
        execute_wire(self.inner, command, self.wire_id.to_owned(), cancel, || {
            if super::catalog::expiry_now(self.clock)
                .checked_add(self.completion_seconds)
                .is_none_or(|deadline| deadline >= self.registered_until)
            {
                return Err(TransportError::Retryable(
                    "catalog reservation expired before preparation dispatch".into(),
                ));
            }
            Ok(())
        })
        .await
    }
}
