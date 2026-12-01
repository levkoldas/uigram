//! Durable forwarding/copying, backed by the common operation journal.
use super::{Command, Outcome, Transport};
use crate::{
    model::BotId, operation, receipt::Protocol, store::OperationId, transport::TransportError,
};
pub use operation::Config;
use tokio_util::sync::CancellationToken;
pub type Journal = operation::Journal<Command>;
pub type Error = operation::Error<Outcome>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Status = operation::Status<Outcome>;
pub type Resolution = operation::Resolution<Outcome>;

impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "uigram:forward:";
    const VIEWPORT: &'static str = "__uigram_forward";
    const RECEIPT_OVERHEAD: usize = 4 * super::MAX_RESPONSE_BYTES + 32_768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        self.protocol()
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.validate_at(now)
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
        self.complete()
    }
    fn has_deliveries(&self) -> bool {
        !self.deliveries.is_empty()
    }
    fn preserves(&self, partial: &Self) -> bool {
        partial
            .deliveries
            .iter()
            .all(|v| self.deliveries.contains(v))
            && partial.not_sent.iter().all(|v| self.not_sent.contains(v))
    }
}
#[async_trait::async_trait]
impl<T: Transport + ?Sized> operation::Transport<Command> for T {
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        self.protocol()
    }
    async fn execute(
        &self,
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, TransportError> {
        self.forward(command, cancel).await
    }
}
impl operation::Journal<Command> {
    pub async fn forward(
        &self,
        transport: &(impl Transport + ?Sized),
        command: &Command,
        cancel: &CancellationToken,
    ) -> Result<Outcome, Error> {
        self.execute(transport, command, cancel).await
    }
}
