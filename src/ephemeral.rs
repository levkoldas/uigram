//! Native ephemeral observations without a routable peer.
use crate::{
    event::{RawFormat, RawUpdate},
    model::{BotId, MessageId, Peer, UserId, ValidationError},
};
use serde::{Deserialize, Serialize};

pub const MAX_OBSERVATION_BYTES: usize = 1024 * 1024;

/// Received evidence, not a delivery address. The envelope's fallback scope is
/// application storage context and must not be used as the message's source.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observed {
    pub bot: BotId,
    pub id: MessageId,
    pub sender: Peer,
    pub receiver: UserId,
    pub outgoing: bool,
    pub date: u64,
    pub thread: Option<MessageId>,
    pub chat_instance: Option<i64>,
    pub anchor: Option<MessageId>,
    pub welcome_template: bool,
    pub protected: bool,
    pub caption_above: bool,
    pub text: String,
    pub entities: crate::text::ReceivedEntities,
    pub media: Option<Box<crate::received_media::Received>>,
    pub reply: Option<Box<crate::reply::Received>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keyboard: Option<Box<crate::keyboard::Received>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rich: Option<Box<crate::rich::received::Received>>,
    /// The complete EphemeralMessage retains rich content, markup and extensions.
    pub raw: RawUpdate,
}
impl Observed {
    pub fn validate(&self, bot: BotId) -> Result<(), ValidationError> {
        let invalid = || ValidationError::Reply("invalid peerless ephemeral observation");
        if bot.0 <= 0
            || self.bot != bot
            || self.id.0 <= 0
            || self.sender.bare_id() <= 0
            || self.receiver.0 <= 0
            || self.date > i32::MAX as u64
            || self.thread.is_some_and(|v| v.0 <= 0)
            || self.anchor.is_some_and(|v| v.0 <= 0)
            || self.text.len() > 65536
            || self.raw.bytes.is_empty()
            || self.raw.bytes.len() > MAX_OBSERVATION_BYTES
            || !matches!(self.raw.format, RawFormat::Mtproto { layer: 1.. })
        {
            return Err(invalid());
        }
        self.entities.validate(&self.text)?;
        if self
            .entities
            .unmapped
            .iter()
            .any(|v| v.format != self.raw.format)
            || self
                .entities
                .unmapped
                .iter()
                .map(|v| v.bytes.len())
                .try_fold(0usize, usize::checked_add)
                .is_none_or(|bytes| bytes > 65536)
        {
            return Err(invalid());
        }
        if let Some(media) = &self.media {
            media.validate()?;
            if media.bot != bot
                || media.protocol != crate::receipt::Protocol::Native
                || media.raw.format != self.raw.format
                || media.origin.is_some()
            {
                return Err(invalid());
            }
        }
        if let Some(reply) = &self.reply {
            reply.validate_for(bot)?;
            if reply.protocol() != crate::receipt::Protocol::Native {
                return Err(invalid());
            }
        }
        if let Some(keyboard) = &self.keyboard {
            keyboard.validate()?;
            if keyboard.protocol != crate::receipt::Protocol::Native
                || keyboard.raw.format != self.raw.format
            {
                return Err(invalid());
            }
        }
        if let Some(rich) = &self.rich {
            rich.validate_for(bot)?;
            if rich.protocol != crate::receipt::Protocol::Native
                || rich.origin.is_some()
                || rich.raw.format != self.raw.format
                || rich.protected != Some(self.protected)
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}
impl std::fmt::Debug for Observed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PeerlessEphemeral([redacted])")
    }
}
