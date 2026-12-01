//! Durable business-account stories. Publication is separate from upload success.
use crate::{
    asset::Source,
    business::Account,
    event::RawFormat,
    model::{BotId, Peer},
    operation,
    receipt::{self, HttpObject, Protocol},
    store::OperationId,
    text::Text,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

mod area;
pub use area::{Address, Area, AreaKind, Position};
mod received;
pub use received::{Details, Forward, MediaKind, Shared, State, Update};
mod native;
pub use native::{Music, NativeOptions, Privacy};

pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("story response lacks a matching confirmation".into())
}

/// Story IDs have meaning only together with their original owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reference {
    pub owner: Peer,
    pub id: i32,
}
impl Reference {
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.owner.bare_id() <= 0 || matches!(self.owner, Peer::Group(_)) || self.id <= 0 {
            return Err(invalid("invalid story reference"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Content {
    /// HTTP requires a 1080x1920 image. Actual image decoding is Telegram's job.
    Photo { source: Source },
    /// Supply streamable 720x1280 MPEG4/H.265 with one-second keyframe intervals.
    /// Metadata validation does not transcode or verify the supplied video codec.
    Video {
        source: Source,
        #[serde(serialize_with = "crate::codec::serialize_optional_finite")]
        duration: Option<f64>,
        #[serde(serialize_with = "crate::codec::serialize_optional_finite")]
        cover_frame_timestamp: Option<f64>,
        is_animation: bool,
    },
}
impl Content {
    pub fn source(&self) -> &Source {
        match self {
            Self::Photo { source } | Self::Video { source, .. } => source,
        }
    }
    pub fn max_bytes(&self, protocol: Protocol) -> u64 {
        match (self, protocol) {
            (Self::Photo { .. }, Protocol::BotApi) => 10 * 1024 * 1024,
            _ => 30 * 1024 * 1024,
        }
    }
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        self.source().validate(self.max_bytes(protocol))?;
        if let Self::Video {
            duration,
            cover_frame_timestamp,
            ..
        } = self
            && (duration.is_some_and(|v| !v.is_finite() || !(0.0..=60.0).contains(&v))
                || cover_frame_timestamp.is_some_and(|v| !v.is_finite() || v < 0.0))
        {
            return Err(invalid("invalid story video duration or cover timestamp"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Definition {
    pub content: Content,
    pub caption: Text,
    pub areas: Vec<Area>,
}
impl Definition {
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        self.content.validate(protocol)?;
        self.caption
            .validate(2048, true)
            .map_err(|e| invalid(&e.to_string()))?;
        area::validate(&self.areas, protocol)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Lifetime {
    SixHours,
    TwelveHours,
    OneDay,
    TwoDays,
}
impl Lifetime {
    pub fn seconds(self) -> i32 {
        match self {
            Self::SixHours => 21600,
            Self::TwelveHours => 43200,
            Self::OneDay => 86400,
            Self::TwoDays => 172800,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Publication {
    pub lifetime: Lifetime,
    pub post_to_chat_page: bool,
    pub protect_content: bool,
}
impl Default for Publication {
    fn default() -> Self {
        Self {
            lifetime: Lifetime::OneDay,
            post_to_chat_page: false,
            protect_content: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Action {
    Post {
        definition: Definition,
        publication: Publication,
    },
    Edit {
        id: i32,
        definition: Definition,
    },
    Repost {
        from: Account,
        id: i32,
        publication: Publication,
    },
    Delete {
        id: i32,
    },
}
impl Action {
    pub fn definition(&self) -> Option<&Definition> {
        match self {
            Self::Post { definition, .. } | Self::Edit { definition, .. } => Some(definition),
            _ => None,
        }
    }
    pub fn existing_id(&self) -> Option<i32> {
        match self {
            Self::Edit { id, .. } | Self::Delete { id } => Some(*id),
            _ => None,
        }
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Command {
    pub id: OperationId,
    pub bot: BotId,
    pub protocol: Protocol,
    pub account: Account,
    pub action: Action,
    /// Native business-story controls. HTTP rejects these before any I/O.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<NativeOptions>,
}
impl std::fmt::Debug for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoryCommand")
            .field("id", &self.id)
            .field("bot", &self.bot)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0 || self.bot != bot || self.protocol != protocol || self.id.0.is_nil() {
            return Err(invalid("invalid story operation, bot or protocol"));
        }
        self.account.validate(protocol)?;
        if let Some(options) = &self.native {
            options.validate(self.bot, protocol, &self.action)?;
        }
        if let Some(definition) = self.action.definition() {
            definition.validate(protocol)?;
        }
        match &self.action {
            Action::Edit { id, .. } | Action::Delete { id } | Action::Repost { id, .. }
                if *id <= 0 =>
            {
                return Err(invalid("invalid story ID"));
            }
            _ => {}
        }
        if let Action::Repost { from, .. } = &self.action {
            from.validate(protocol)?;
        }
        Ok(())
    }
    pub fn validate_at(&self, now: u64) -> Result<(), TransportError> {
        if let Some(definition) = self.action.definition() {
            definition
                .caption
                .validate_dates_at(now)
                .map_err(|e| invalid(&e.to_string()))?;
        }
        Ok(())
    }
    /// Stable for the life of this operation, including after process restart.
    pub fn random_id(&self) -> i64 {
        self.id.random_id()
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "story:";
    const VIEWPORT: &'static str = "story";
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Confirmation {
    /// Telegram returned the story identity; HTTP does not echo its content.
    Published {
        raw: RawResponse,
    },
    Deleted {
        raw: RawResponse,
    },
    /// An explicit unchanged-edit rejection; no story body was returned.
    AlreadyCurrent,
}

pub(crate) fn http_result<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, TransportError> {
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(uncertain());
    }
    receipt::http_success(bytes).ok_or_else(uncertain)
}

pub(crate) const NATIVE_DELETED_BYTES: usize = 3 * size_of::<i32>();

// A one-item boxed Vector<int> is independent of the TL layer. Compare or
// retain its complete wire representation without allocating a temporary Vec.
pub(crate) fn native_deleted_bytes(id: i32) -> [u8; NATIVE_DELETED_BYTES] {
    let mut bytes = [0; NATIVE_DELETED_BYTES];
    bytes[..4].copy_from_slice(&receipt::TL_VECTOR.to_le_bytes());
    bytes[4] = 1;
    bytes[8..].copy_from_slice(&id.to_le_bytes());
    bytes
}

pub(crate) fn http_response_id(command: &Command, bytes: &[u8]) -> Result<i32, TransportError> {
    if let Action::Delete { id } = command.action {
        return http_result::<bool>(bytes)?
            .then_some(id)
            .ok_or_else(uncertain);
    }
    #[derive(Deserialize)]
    struct Story<'a> {
        id: i32,
        #[serde(borrow)]
        chat: HttpObject<Chat<'a>>,
    }
    #[derive(Deserialize)]
    struct Chat<'a> {
        id: i64,
        #[serde(rename = "type", borrow)]
        kind: Cow<'a, str>,
    }
    let HttpObject(Story {
        id,
        chat: HttpObject(chat),
    }) = http_result(bytes)?;
    if chat.id != command.account.owner.0
        || chat.kind != "private"
        || id <= 0
        || command
            .action
            .existing_id()
            .is_some_and(|expected| expected != id)
    {
        return Err(uncertain());
    }
    Ok(id)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub story: Reference,
    pub confirmation: Confirmation,
}
impl Outcome {
    /// Assemble a receipt only after the adapter has verified the response.
    #[cfg(any(feature = "telegram", feature = "bot-api"))]
    pub(crate) fn confirmed(command: &Command, id: i32, raw: RawResponse) -> Self {
        let confirmation = if matches!(command.action, Action::Delete { .. }) {
            Confirmation::Deleted { raw }
        } else {
            Confirmation::Published { raw }
        };
        Self {
            command: command.clone(),
            story: Reference {
                owner: Peer::User(command.account.owner.0),
                id,
            },
            confirmation,
        }
    }

    pub fn validate(&self) -> Result<(), TransportError> {
        self.command
            .validate(self.command.bot, self.command.protocol)
            .map_err(|_| uncertain())?;
        self.story.validate().map_err(|_| uncertain())?;
        if self.story.owner != Peer::User(self.command.account.owner.0)
            || self
                .command
                .action
                .existing_id()
                .is_some_and(|id| id != self.story.id)
        {
            return Err(uncertain());
        }
        let raw = match (&self.command.action, &self.confirmation) {
            (Action::Delete { .. }, Confirmation::Deleted { raw }) => raw,
            (Action::Edit { .. }, Confirmation::AlreadyCurrent) => return Ok(()),
            (
                Action::Post { .. } | Action::Edit { .. } | Action::Repost { .. },
                Confirmation::Published { raw },
            ) => raw,
            _ => return Err(uncertain()),
        };
        if raw.bytes.is_empty() || raw.bytes.len() > MAX_RESPONSE_BYTES {
            return Err(uncertain());
        }
        let id = match (&raw.format, self.command.protocol, &self.command.action) {
            (RawFormat::BotApi, Protocol::BotApi, _) => {
                http_response_id(&self.command, &raw.bytes)?
            }
            (RawFormat::Mtproto { layer: 1.. }, Protocol::Native, Action::Delete { id })
                if raw.bytes.as_ref() == native_deleted_bytes(*id) =>
            {
                *id
            }
            #[cfg(feature = "telegram")]
            (RawFormat::Mtproto { layer }, Protocol::Native, action)
                if *layer == crate::telegram::LAYER as u32
                    && !matches!(action, Action::Delete { .. }) =>
            {
                crate::telegram::story::decode_publication_id(&self.command, &raw.bytes)?
            }
            _ => return Err(uncertain()),
        };
        (id == self.story.id).then_some(()).ok_or_else(uncertain)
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
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) fn unchanged(command: &Command) -> Result<Outcome, TransportError> {
    let Action::Edit { id, .. } = command.action else {
        return Err(uncertain());
    };
    let outcome = Outcome {
        command: command.clone(),
        story: Reference {
            owner: Peer::User(command.account.owner.0),
            id,
        },
        confirmation: Confirmation::AlreadyCurrent,
    };
    outcome.validate()?;
    Ok(outcome)
}
