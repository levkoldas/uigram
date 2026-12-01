//! Localized observations and durable edits of the authenticated bot's profile.
use crate::{
    event::RawFormat,
    model::BotId,
    operation,
    receipt::{Protocol, http_boolean_acknowledged},
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

pub const MAX_RESPONSE_BYTES: usize = 64 * 1024;
pub type Journal = operation::Journal<Command>;

pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("bot profile change lacks an acknowledgement".into())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Locale {
    pub bot: BotId,
    /// Empty selects the fallback. Otherwise use a lowercase ISO 639-1 code.
    pub language_code: String,
}
impl Locale {
    pub(crate) fn validate(&self, bot: BotId) -> Result<(), TransportError> {
        if self.bot != bot || bot.0 <= 0 {
            return Err(TransportError::Invalid(
                "wrong bot for profile locale".into(),
            ));
        }
        if !crate::model::is_language_code(&self.language_code) {
            return Err(TransportError::Invalid(
                "bot profile language must be empty or two lowercase letters".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Field {
    Name,
    ShortDescription,
    Description,
}

/// `None` leaves a field unchanged on writes, or denotes an unrequested field
/// on reads. `Some("")` is an explicit empty value, not omission.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fields {
    pub name: Option<String>,
    pub short_description: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub locale: Locale,
    pub protocol: Protocol,
    /// Native can edit all selected fields in one RPC; HTTP requires one field.
    pub patch: Fields,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.locale.validate(bot)?;
        if self.protocol != protocol || self.id.0.is_nil() {
            return Err(TransportError::Invalid(
                "invalid bot profile operation identity".into(),
            ));
        }
        let mut selected = 0;
        for (value, max) in [
            (&self.patch.name, 64),
            (&self.patch.short_description, 120),
            (&self.patch.description, 512),
        ] {
            if let Some(value) = value {
                selected += 1;
                if value.chars().take(max + 1).count() > max || value.contains('\0') {
                    return Err(TransportError::Invalid(
                        "invalid bot profile field value".into(),
                    ));
                }
            }
        }
        if selected == 0 || (protocol == Protocol::BotApi && selected != 1) {
            return Err(TransportError::Invalid(
                "bot profile patch must select fields; HTTP accepts exactly one".into(),
            ));
        }
        Ok(())
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "bot-profile:";
    const VIEWPORT: &'static str = "bot-profile";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 4096;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.locale.bot
    }
    fn protocol(&self) -> Protocol {
        self.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _: u64) -> Result<(), TransportError> {
        self.validate(self.locale.bot, self.protocol)
    }
}

/// Confirmation of the exact patch, not a claim about currently displayed text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub command: Command,
    pub raw: RawResponse,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.locale.bot, self.command.protocol)
            .map_err(|_| uncertain())?;
        if self.raw.bytes.len() > MAX_RESPONSE_BYTES {
            return Err(uncertain());
        }
        let accepted = match (self.command.protocol, &self.raw.format) {
            (Protocol::Native, RawFormat::Mtproto { layer: 1.. }) => {
                self.raw.bytes.as_ref() == 0x9972_75b5_u32.to_le_bytes()
            }
            (Protocol::BotApi, RawFormat::BotApi) => http_boolean_acknowledged(&self.raw.bytes),
            _ => false,
        };
        if accepted { Ok(()) } else { Err(uncertain()) }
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Read {
    NativeAll,
    Http(Field),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub locale: Locale,
    pub read: Read,
}

/// An exact response to the requested locale. Fallback behavior is owned by
/// Telegram, not inferred from an empty field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub query: Query,
    pub fields: Fields,
    pub raw: RawResponse,
}

#[async_trait::async_trait]
pub trait ReadTransport: Send + Sync {
    async fn bot_profile(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Observation, TransportError>;
}
