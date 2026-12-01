//! Bot-authorized changes to a user's emoji status.
use crate::{
    event::RawFormat,
    model::{BotId, UserId},
    operation,
    reaction::CustomEmojiId,
    receipt::{Protocol, http_boolean_acknowledged},
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};

pub const MAX_RESPONSE_BYTES: usize = 64 * 1024;
pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;

pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("emoji status mutation lacks a valid acknowledgement".into())
}

/// A mutation intent, separate from observed profile appearance. Collectible
/// observations cannot be submitted as custom emoji commands.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Action {
    Set {
        emoji: CustomEmojiId,
        /// Positive signed-32-bit Unix seconds; None requests no expiry. New
        /// submissions must expire in the future. Receipts remain valid afterward.
        until: Option<u64>,
    },
    Remove,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub bot: BotId,
    pub protocol: Protocol,
    /// Telegram checks the user's current permission grant at submission time.
    pub user: UserId,
    pub action: Action,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot != bot
            || bot.0 <= 0
            || self.protocol != protocol
            || self.id.0.is_nil()
            || self.user.0 <= 0
        {
            return Err(invalid("invalid emoji status operation identity"));
        }
        if let Action::Set { emoji, until } = &self.action {
            match (protocol, emoji) {
                // Telegram emits signed decimal IDs in profile reads and parses
                // both signed and unsigned decimal spellings for this setter.
                (Protocol::BotApi, CustomEmojiId::BotApi(id)) if id.starts_with('-') => {
                    if id.len() > 32 || !id.parse::<i64>().is_ok_and(|id| id < 0) {
                        return Err(invalid("invalid emoji status custom emoji identity"));
                    }
                }
                _ => crate::sticker::validate_emoji_id(emoji, protocol)?,
            }
            if until.is_some_and(|until| until == 0 || until > i32::MAX as u64) {
                return Err(invalid("invalid emoji status expiry"));
            }
        }
        Ok(())
    }
    /// Current submission eligibility; unlike `validate`, this depends on time.
    pub fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.validate(self.bot, self.protocol)?;
        if matches!(self.action, Action::Set { until: Some(until), .. } if until <= now) {
            return Err(invalid("emoji status expiry must be in the future"));
        }
        Ok(())
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "profile_emoji_status:";
    const VIEWPORT: &'static str = "profile_emoji_status";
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
    fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.validate_at(now)
    }
}

/// Acknowledges only this command. Other writers, revocation and automatic
/// expiry can change the status afterward; this is not a current profile read.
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
