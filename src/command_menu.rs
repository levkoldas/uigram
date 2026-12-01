//! Scoped, localized Telegram command menus, independent of application routing.
use crate::{
    event::RawFormat,
    model::{BotId, Peer, UserId},
    operation,
    receipt::{Protocol, http_boolean_acknowledged},
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use tokio_util::sync::CancellationToken;

pub const MAX_COMMANDS: usize = 100;
/// Inbound safety cap, independent of Telegram's write limit.
pub const MAX_OBSERVED_COMMANDS: usize = 1024;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_NAME_BYTES: usize = 32;
pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;

pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
#[cfg(any(feature = "bot-api", feature = "telegram"))]
pub(crate) fn response_limit() -> TransportError {
    invalid("command-menu response exceeds resource bounds")
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("command-menu mutation lacks a valid acknowledgement".into())
}
pub(crate) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_BYTES
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Definition {
    /// Excludes the slash and bot username.
    pub name: String,
    pub description: String,
    pub ephemeral: bool,
}
impl Definition {
    pub fn validate(&self) -> Result<(), TransportError> {
        if !valid_name(&self.name)
            || !(1..=256).contains(&self.description.chars().take(257).count())
            || self.description.contains('\0')
        {
            return Err(invalid("invalid command name or description"));
        }
        Ok(())
    }
}

pub(crate) fn validate_observed(name: &str, description: &str) -> Result<(), TransportError> {
    // Server observations retain wire order, duplicates and future grammar.
    if name.is_empty() || name.len() > 4096 || description.len() > 65536 {
        return Err(invalid("command-menu observation exceeds resource bounds"));
    }
    Ok(())
}
impl std::fmt::Debug for Definition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommandDefinition")
            .field("ephemeral", &self.ephemeral)
            .finish_non_exhaustive()
    }
}

/// Peer::Channel represents a supergroup here. Telegram checks its actual kind;
/// broadcast channels and channel direct-message chats cannot have command menus.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Scope {
    Default,
    AllPrivateChats,
    AllGroupChats,
    AllChatAdministrators,
    Chat { peer: Peer },
    ChatAdministrators { peer: Peer },
    ChatMember { peer: Peer, user: UserId },
}
impl Scope {
    pub fn peer(&self) -> Option<Peer> {
        match *self {
            Self::Chat { peer }
            | Self::ChatAdministrators { peer }
            | Self::ChatMember { peer, .. } => Some(peer),
            _ => None,
        }
    }
    pub fn user(&self) -> Option<UserId> {
        match *self {
            Self::ChatMember { user, .. } => Some(user),
            _ => None,
        }
    }
    fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        if let Some(peer) = self.peer()
            && (peer.bare_id() <= 0
                || (protocol == Protocol::BotApi && peer.bot_api_id().is_none()))
        {
            return Err(invalid("invalid command-menu peer"));
        }
        if matches!(
            self,
            Self::ChatAdministrators {
                peer: Peer::User(_)
            } | Self::ChatMember {
                peer: Peer::User(_),
                ..
            }
        ) || self.user().is_some_and(|u| u.0 <= 0)
        {
            return Err(invalid(
                "command-menu member/admin scope requires a group and valid user",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub bot: BotId,
    pub protocol: Protocol,
    pub scope: Scope,
    /// Empty selects the language fallback. Otherwise a lowercase two-letter
    /// ISO 639-1 code; syntax is checked locally, language support by Telegram.
    pub language_code: String,
}
impl Selection {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0 || self.bot != bot || self.protocol != protocol {
            return Err(invalid(
                "command-menu selection belongs to another bot or protocol",
            ));
        }
        if !crate::model::is_language_code(&self.language_code) {
            return Err(invalid(
                "command-menu language must be empty or two lowercase letters",
            ));
        }
        self.scope.validate(protocol)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Action {
    /// Replace this exact scope/language list, in the supplied display order.
    /// An empty list is sent as an empty list, without changing to a reset RPC.
    Replace { commands: Vec<Definition> },
    /// Remove this scope/language list, allowing Telegram's higher-level fallback.
    Reset,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub selection: Selection,
    pub action: Action,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.selection.validate(bot, protocol)?;
        if self.id.0.is_nil() {
            return Err(invalid("command-menu operation requires a non-nil ID"));
        }
        if let Action::Replace { commands } = &self.action {
            if commands.len() > MAX_COMMANDS {
                return Err(invalid("at most 100 command-menu definitions are allowed"));
            }
            let mut names = BTreeSet::new();
            for command in commands {
                command.validate()?;
                if !names.insert(command.name.as_str()) {
                    return Err(invalid("duplicate command-menu name"));
                }
            }
        }
        Ok(())
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "command-menu:";
    const VIEWPORT: &'static str = "command-menu";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.selection.bot
    }
    fn protocol(&self) -> Protocol {
        self.selection.protocol
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _: u64) -> Result<(), TransportError> {
        self.validate(self.selection.bot, self.selection.protocol)
    }
}

fn valid_raw(raw: &RawResponse, protocol: Protocol) -> bool {
    !raw.bytes.is_empty()
        && raw.bytes.len() <= MAX_RESPONSE_BYTES
        && matches!(
            (protocol, &raw.format),
            (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                | (Protocol::BotApi, RawFormat::BotApi)
        )
}
/// Acknowledgement of this replacement/reset. It does not establish the list
/// currently visible to an individual user or coordinate independent writers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub command: Command,
    pub raw: RawResponse,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.selection.bot, self.command.selection.protocol)
            .map_err(|_| uncertain())?;
        if !valid_raw(&self.raw, self.command.selection.protocol) {
            return Err(uncertain());
        }
        match self.command.selection.protocol {
            Protocol::Native if self.raw.bytes.as_ref() == 0x9972_75b5u32.to_le_bytes() => Ok(()),
            Protocol::BotApi if http_boolean_acknowledged(&self.raw.bytes) => Ok(()),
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

/// The exact requested scope/language list. An empty response does not identify
/// the fallback list displayed by Telegram's clients.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Menu {
    pub selection: Selection,
    pub commands: Vec<Definition>,
    /// Exact HTTP envelope or complete canonical native vector bytes at the recorded TL layer.
    pub raw: RawResponse,
}
impl Menu {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.selection
            .validate(self.selection.bot, self.selection.protocol)?;
        if !valid_raw(&self.raw, self.selection.protocol)
            || self.commands.len() > MAX_OBSERVED_COMMANDS
        {
            return Err(invalid(
                "invalid command-menu observation protocol or bounds",
            ));
        }
        for command in &self.commands {
            validate_observed(&command.name, &command.description)?;
        }
        Ok(())
    }
}
#[async_trait::async_trait]
pub trait ReadTransport: Send + Sync {
    /// One exact-scope read. No automatic fallback traversal or write retry.
    async fn command_menu(
        &self,
        selection: &Selection,
        cancel: &CancellationToken,
    ) -> Result<Menu, TransportError>;
}
