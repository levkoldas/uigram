//! Durable single administration mutations, retaining intent and uncertain outcomes.
//! The adapters keep their existing one-attempt API and wire semantics.
use super::{InviteCommand, InviteOutcome, JoinDecision, JoinRequestTarget, ModerationCommand};
#[cfg(any(feature = "telegram", feature = "bot-api"))]
use super::{InviteTransport, JoinRequestTransport, ModerationTransport};
use crate::{
    model::{BotId, Peer},
    operation, reaction,
    receipt::Protocol,
    store::OperationId,
    transport::TransportError,
};
use serde::{Deserialize, Serialize};
#[cfg(any(feature = "telegram", feature = "bot-api"))]
use tokio_util::sync::CancellationToken;

mod invite_receipt;

pub type Journal = operation::Journal<Command>;
pub type Error = operation::Error<Outcome>;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Action {
    Moderation(ModerationCommand),
    Invite(InviteCommand),
    Reaction(reaction::Command),
    Join {
        target: JoinRequestTarget,
        decision: JoinDecision,
    },
}

/// A stable ID is scoped to the bot across action kinds, chats and protocols.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub protocol: Protocol,
    pub action: Action,
}
impl Command {
    pub fn bot(&self) -> BotId {
        match &self.action {
            Action::Moderation(command) => command.bot,
            Action::Invite(command) => command.bot,
            Action::Reaction(command) => command.bot,
            Action::Join { target, .. } => target.bot,
        }
    }
    pub fn chat(&self) -> Peer {
        match &self.action {
            Action::Moderation(command) => command.chat,
            Action::Invite(command) => command.chat,
            Action::Reaction(command) => command.chat,
            Action::Join { target, .. } => target.chat,
        }
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.id.0.is_nil() || self.protocol != protocol {
            return Err(invalid());
        }
        match &self.action {
            Action::Moderation(command) => command.validate(bot, protocol)?,
            Action::Invite(command) => command.validate(bot, protocol)?,
            Action::Reaction(command) => {
                command.validate(bot, protocol)?;
                if protocol == Protocol::BotApi
                    && (command.chat.bot_api_id().is_none()
                        || matches!(
                            command.operation,
                            reaction::Operation::RemoveFromMessage { participant, .. }
                                | reaction::Operation::RemoveFromHistory { participant, .. }
                                if participant.bot_api_id().is_none()
                        ))
                {
                    return Err(invalid());
                }
            }
            Action::Join { target, .. } => target.validate(bot, protocol)?,
        }
        Ok(())
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "administration-action:";
    const VIEWPORT: &'static str = "administration-action";
    // Complete 4 MiB wire response plus both returned descriptions, JSON
    // escaping and the nested invite command. The default journal bound fits.
    const RECEIPT_OVERHEAD: usize = invite_receipt::MAX_ENCODED_BYTES + 1024 * 1024;
    fn receipt_overhead(&self) -> usize {
        if matches!(self.action, Action::Invite(_)) {
            Self::RECEIPT_OVERHEAD
        } else {
            1024
        }
    }
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.bot()
    }
    fn protocol(&self) -> Protocol {
        self.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _: u64) -> Result<(), TransportError> {
        // Dates remain absolute Telegram intent, never extended by resuming.
        self.validate(self.bot(), self.protocol)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Receipt {
    /// Confirms this RPC, not present membership, permissions or reactions.
    Acknowledged,
    /// Typed invite state plus the complete original response, compactly stored.
    Invite(#[serde(with = "invite_receipt")] Box<InviteOutcome>),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub command: Command,
    pub receipt: Receipt,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.bot(), self.command.protocol)
            .map_err(|_| uncertain())?;
        match (&self.command.action, &self.receipt) {
            (Action::Invite(command), Receipt::Invite(outcome)) if *command == outcome.command => {
                outcome.validate().map_err(|_| uncertain())?;
            }
            (
                Action::Moderation(_) | Action::Reaction(_) | Action::Join { .. },
                Receipt::Acknowledged,
            ) => {}
            _ => return Err(uncertain()),
        }
        Ok(())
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
    }
    fn preserves(&self, previous: &Self) -> bool {
        self == previous
    }
}
fn invalid() -> TransportError {
    TransportError::Invalid("invalid durable administration intent".into())
}
fn uncertain() -> TransportError {
    TransportError::Uncertain("invalid or mismatched administration confirmation".into())
}

#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) async fn dispatch<T>(
    transport: &T,
    bot: BotId,
    protocol: Protocol,
    command: &Command,
    cancel: &CancellationToken,
) -> Result<Outcome, TransportError>
where
    T: ModerationTransport + InviteTransport + reaction::Transport + JoinRequestTransport + ?Sized,
{
    command.validate(bot, protocol)?;
    let result = async {
        Ok(match &command.action {
            Action::Moderation(value) => {
                transport.moderate(value, cancel).await?;
                Receipt::Acknowledged
            }
            Action::Invite(value) => {
                let outcome = transport.manage_invite(value, cancel).await?;
                if outcome.command != *value {
                    return Err(uncertain());
                }
                // The built-in adapters project from the wire response. The
                // journal independently checks wire evidence at its boundary.
                Receipt::Invite(Box::new(outcome))
            }
            Action::Reaction(value) => {
                transport.apply_reaction(value, cancel).await?;
                Receipt::Acknowledged
            }
            Action::Join { target, decision } => {
                transport
                    .decide_join_request(target, *decision, cancel)
                    .await?;
                Receipt::Acknowledged
            }
        })
    }
    .await;
    let receipt = match result {
        Err(TransportError::NotModified | TransportError::PaymentFormExpired) => {
            return Err(uncertain());
        }
        result => result?,
    };
    Ok(Outcome {
        command: command.clone(),
        receipt,
    })
}
crate::stars::redacted!(Action, Command, Receipt, Outcome);
