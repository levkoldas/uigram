//! Durable organization verification of exact Telegram peers.
use crate::{
    event::RawFormat,
    model::{BotId, Peer},
    operation,
    receipt::{Protocol, http_boolean_acknowledged},
    store::OperationId,
    text::{EntityKind, Text},
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};

pub const MAX_DESCRIPTION_CHARACTERS: usize = 70;
pub const MAX_RESPONSE_BYTES: usize = 64 * 1024;
pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;

pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("verification mutation lacks a valid acknowledgement".into())
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Action {
    /// Verify on behalf of the authenticated bot's organization. Empty text uses
    /// its default description. Only explicit text links are supported.
    Set {
        description: Text,
    },
    Remove,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub bot: BotId,
    pub protocol: Protocol,
    /// Stable user, basic-group or channel ID, without a topic/business context.
    /// Telegram checks eligibility and rejects channel direct-message chats.
    pub peer: Peer,
    pub action: Action,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot != bot || bot.0 <= 0 || self.protocol != protocol || self.id.0.is_nil() {
            return Err(invalid("invalid verification operation identity"));
        }
        if self.peer.bare_id() <= 0
            || (protocol == Protocol::BotApi && self.peer.bot_api_id().is_none())
        {
            return Err(invalid("invalid verification peer"));
        }
        if let Action::Set { description } = &self.action {
            description
                .validate(MAX_DESCRIPTION_CHARACTERS, true)
                .map_err(|e| invalid(&e.to_string()))?;
            if description
                .entities
                .iter()
                .any(|e| !matches!(e.kind, EntityKind::Link { .. }))
            {
                return Err(invalid("verification descriptions support only text links"));
            }
        }
        Ok(())
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "verification:";
    const VIEWPORT: &'static str = "verification";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        self.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _: u64) -> Result<(), TransportError> {
        self.validate(self.bot, self.protocol)
    }
}

/// Acknowledges this command only; it does not establish current verification
/// after another writer changes it or prove that the verified party is trustworthy.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub command: Command,
    pub raw: RawResponse,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.bot, self.command.protocol)
            .map_err(|_| uncertain())?;
        if self.raw.bytes.is_empty() || self.raw.bytes.len() > MAX_RESPONSE_BYTES {
            return Err(uncertain());
        }
        match (self.command.protocol, &self.raw.format) {
            (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                if self.raw.bytes.as_ref() == 0x9972_75b5u32.to_le_bytes() =>
            {
                Ok(())
            }
            (Protocol::BotApi, RawFormat::BotApi) if http_boolean_acknowledged(&self.raw.bytes) => {
                Ok(())
            }
            _ => Err(uncertain()),
        }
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
crate::stars::redacted!(Action, Command, Outcome);
