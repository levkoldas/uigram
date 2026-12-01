//! Durable business profile photos, native artwork and current-photo removal.
use super::{Account, control};
use crate::{
    asset::Source,
    model::BotId,
    operation,
    reaction::CustomEmojiId,
    receipt::Protocol,
    sticker::SetId,
    store::OperationId,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};

pub type Journal = operation::Journal<Command>;
pub type Snapshot = operation::Snapshot<Command>;
pub type Error = operation::Error<Outcome>;
pub const MAX_RESPONSE_BYTES: usize = control::MAX_RESPONSE_BYTES;
pub(crate) fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}
pub(crate) fn uncertain() -> TransportError {
    TransportError::Uncertain("business profile photo lacks a valid acknowledgement".into())
}
fn validate_frame(timestamp: Option<f64>) -> Result<(), TransportError> {
    if timestamp.is_some_and(|t| !t.is_finite() || !(0.0..=10.0).contains(&t)) {
        return Err(invalid(
            "profile animation frame must be finite and within 0–10 seconds",
        ));
    }
    Ok(())
}

/// Existing Telegram artwork; no image or video upload is required.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ArtworkContent {
    CustomEmoji(CustomEmojiId),
    /// Regular or mask sticker, identified within its set. Telegram checks eligibility.
    Sticker {
        set: SetId,
        document_id: i64,
    },
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artwork {
    pub content: ArtworkContent,
    /// One solid RGB24 color, two for a gradient, or three/four for a freeform gradient.
    /// Order is significant. Alpha bytes are rejected, not discarded.
    pub background_colors: Vec<u32>,
    #[serde(serialize_with = "crate::codec::serialize_optional_finite")]
    pub main_frame_timestamp: Option<f64>,
}
impl Artwork {
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        if protocol != Protocol::Native {
            return Err(TransportError::Unsupported(
                "emoji/sticker profile artwork requires native Telegram".into(),
            ));
        }
        match &self.content {
            ArtworkContent::CustomEmoji(CustomEmojiId::Mtproto(id)) if *id != 0 => {}
            ArtworkContent::Sticker { set, document_id } if *document_id != 0 => {
                set.validate(Protocol::Native)?;
            }
            _ => {
                return Err(invalid(
                    "profile artwork requires a native emoji or sticker identity",
                ));
            }
        }
        if !(1..=4).contains(&self.background_colors.len())
            || self.background_colors.iter().any(|c| *c > 0xFFFFFF)
        {
            return Err(invalid(
                "profile artwork requires one to four RGB24 background colors",
            ));
        }
        validate_frame(self.main_frame_timestamp)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Photo {
    Static {
        source: Source,
    },
    Animated {
        source: Source,
        main_frame_timestamp: Option<f64>,
    },
}
impl Photo {
    pub fn source(&self) -> &Source {
        match self {
            Self::Static { source } | Self::Animated { source, .. } => source,
        }
    }
    /// Standard HTTP multipart bounds, also used as native resource bounds.
    pub fn max_bytes(&self) -> u64 {
        match self {
            Self::Static { .. } => 10 * 1024 * 1024,
            Self::Animated { .. } => 50 * 1024 * 1024,
        }
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        self.source().validate(self.max_bytes())?;
        if let Self::Animated {
            main_frame_timestamp,
            ..
        } = self
        {
            validate_frame(*main_frame_timestamp)?;
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Action {
    Set(Photo),
    /// Native emoji/sticker artwork. HTTP rejects this action before I/O.
    SetArtwork(Artwork),
    /// Removes the current main or public photo; a previous main photo may become current.
    Remove,
}
impl Action {
    pub fn photo(&self) -> Option<&Photo> {
        match self {
            Self::Set(p) => Some(p),
            Self::SetArtwork(_) | Self::Remove => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: OperationId,
    pub bot: BotId,
    pub account: Account,
    /// Public/fallback photo, visible when the main photo is hidden by privacy settings.
    pub public: bool,
    pub action: Action,
}
impl Command {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.account.validate(protocol)?;
        if self.bot != bot || bot.0 <= 0 || self.id.0.is_nil() {
            return Err(invalid("invalid profile-photo command identity"));
        }
        match &self.action {
            Action::Set(photo) => photo.validate()?,
            Action::SetArtwork(artwork) => artwork.validate(protocol)?,
            Action::Remove => {}
        }
        Ok(())
    }
}
impl operation::Command for Command {
    type Outcome = Outcome;
    const PREFIX: &'static str = "business-photo:";
    const VIEWPORT: &'static str = "business-photo";
    const RECEIPT_OVERHEAD: usize = MAX_RESPONSE_BYTES * 4 + 32768;
    fn id(&self) -> OperationId {
        self.id
    }
    fn bot(&self) -> BotId {
        self.bot
    }
    fn protocol(&self) -> Protocol {
        self.account.connection.protocol()
    }
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate(bot, protocol)
    }
    fn validate_at(&self, _: u64) -> Result<(), TransportError> {
        self.validate(self.bot, self.account.connection.protocol())
    }
}
/// Acknowledges the requested mutation. It does not snapshot the entire photo history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    pub command: Command,
    pub raw: RawResponse,
}
impl Outcome {
    pub fn validate(&self) -> Result<(), TransportError> {
        let protocol = self.command.account.connection.protocol();
        self.command
            .validate(self.command.bot, protocol)
            .map_err(|_| uncertain())?;
        control::validate_raw(protocol, &self.raw).map_err(|_| uncertain())?;
        if protocol == Protocol::BotApi {
            return Ok(());
        }
        #[cfg(feature = "telegram")]
        if matches!(self.raw.format, crate::event::RawFormat::Mtproto { layer }
            if layer == crate::telegram::LAYER as u32)
        {
            return crate::telegram::business_photo::validate_acknowledgement(
                &self.command,
                &self.raw.bytes,
            );
        }
        Err(uncertain())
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
