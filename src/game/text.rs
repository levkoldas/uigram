//! Durable, explicit game-description/scoreboard text edits.
//!
//! Copy the current launch keyboard into the command and coordinate the edit
//! with screen rendering and score writes. Each operation ID fences one intent;
//! independent commands do not provide a server-side compare-and-set.
use super::{MAX_RESPONSE_BYTES, Outgoing, invalid, require_launch_button, uncertain};
use crate::{
    event::RawFormat,
    model::{BotId, Content, Keyboard, ObservedMessage, RemoteMessage, Retention, Scope, Target},
    operation,
    receipt::Protocol,
    store::OperationId,
    text::Text,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};

pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub id: OperationId,
    pub protocol: Protocol,
    pub scope: Scope,
    pub remote: RemoteMessage,
    pub game: Outgoing,
    pub text: Text,
    /// Complete current inline markup, including the first Game button.
    pub keyboard: Keyboard,
}
impl std::fmt::Debug for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GameTextCommand")
            .field("id", &self.id)
            .field("bot", &self.scope.bot)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}
impl Command {
    /// Capture the observed game and its keyboard. This is a snapshot, not a
    /// lock: serialize subsequent changes to this message in the application.
    pub fn from_observed(
        id: OperationId,
        protocol: Protocol,
        scope: Scope,
        observed: &ObservedMessage,
        text: Text,
    ) -> Result<Self, TransportError> {
        if observed.message.retention == Retention::Immutable {
            return Err(invalid("immutable game cannot be edited"));
        }
        let Content::Game(game) = &observed.message.content else {
            return Err(invalid("text edit requires an observed game"));
        };
        let value = Self {
            id,
            protocol,
            scope,
            remote: observed.remote.clone(),
            game: game.as_ref().clone(),
            text,
            keyboard: observed.message.keyboard.clone(),
        };
        value.validate(value.scope.bot, protocol)?;
        Ok(value)
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.id.0.is_nil() || self.scope.bot != bot || self.protocol != protocol {
            return Err(invalid("invalid game text operation, bot or protocol"));
        }
        self.scope.validate().map_err(|e| invalid(&e.to_string()))?;
        self.text
            .validate(4096, false)
            .map_err(|e| invalid(&e.to_string()))?;
        self.game
            .validate_context(&self.scope, false)
            .and_then(|_| require_launch_button(&self.keyboard))
            .and_then(|_| self.keyboard.validate_context(&self.scope, false))
            .map_err(|e| invalid(&e.to_string()))?;
        match (&self.scope.target, &self.remote) {
            (Target::Chat { peer, .. }, RemoteMessage::Chat(id)) if id.0 > 0 => {
                if protocol == Protocol::BotApi {
                    super::evidence::http_chat_id(*peer)?;
                }
                Ok(())
            }
            (Target::Inline { id }, RemoteMessage::Inline(remote)) if id == remote => {
                protocol
                    .inline_id_payload(id)
                    .ok_or_else(|| invalid("invalid or mismatched game inline identity"))?;
                Ok(())
            }
            _ => Err(invalid("game text target and message disagree")),
        }
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "game-text:";
    const VIEWPORT: &'static str = "game-text";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.scope.bot
    }
    fn protocol(&self) -> Protocol {
        self.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        self.text
            .validate_dates_at(now)
            .map_err(|e| invalid(&e.to_string()))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Confirmation {
    Updated {
        raw: RawResponse,
    },
    /// Telegram explicitly rejected the edit because the requested content and
    /// markup are already current. No message body or game identity was echoed.
    AlreadyCurrent,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub confirmation: Confirmation,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.scope.bot, self.command.protocol)
            .map_err(|_| uncertain())?;
        match &self.confirmation {
            Confirmation::Updated { raw } => Self::validate_response(&self.command, raw),
            Confirmation::AlreadyCurrent => Ok(()),
        }
    }

    pub(crate) fn validate_response(
        command: &Command,
        raw: &RawResponse,
    ) -> Result<(), TransportError> {
        super::validate_raw(raw, command.protocol)?;
        match (&raw.format, &command.scope.target, &command.remote) {
            (
                RawFormat::BotApi,
                Target::Chat {
                    peer,
                    thread,
                    business_connection,
                    ..
                },
                RemoteMessage::Chat(id),
            ) => super::evidence::http_chat(
                &raw.bytes,
                *peer,
                *id,
                business_connection.as_deref(),
                Some((*thread, &command.text.plain)),
            ),
            (RawFormat::BotApi, _, RemoteMessage::Inline(_)) => {
                super::evidence::http_true(&raw.bytes)
            }
            (RawFormat::Mtproto { .. }, _, RemoteMessage::Inline(_)) => {
                super::evidence::native_true(&raw.bytes)
            }
            (RawFormat::Mtproto { layer }, _, RemoteMessage::Chat(_)) => {
                #[cfg(feature = "telegram")]
                if *layer == crate::telegram::LAYER as u32 {
                    return crate::telegram::game::text::validate_chat_receipt(command, &raw.bytes);
                }
                #[cfg(not(feature = "telegram"))]
                let _ = layer;
                Err(uncertain())
            }
            _ => Err(uncertain()),
        }
    }

    pub fn raw(&self) -> Option<&RawResponse> {
        match &self.confirmation {
            Confirmation::Updated { raw } => Some(raw),
            Confirmation::AlreadyCurrent => None,
        }
    }
}
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn unchanged(command: &Command) -> Result<Outcome, TransportError> {
    let outcome = Outcome {
        command: command.clone(),
        confirmation: Confirmation::AlreadyCurrent,
    };
    outcome.validate()?;
    Ok(outcome)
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
