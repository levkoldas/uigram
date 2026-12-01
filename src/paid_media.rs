//! Paid-media publication details and purchase notifications.
//!
//! Purchase notices identify a buyer and an application payload, not a charge,
//! amount, chat, or message. They must not be converted to invoice payments.
use crate::{
    event::RawFormat,
    model::{BotId, MediaKind, MessageId, Peer, UserId},
    receipt::MediaReceipt,
    transport::TransportError,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
mod outgoing;
#[cfg(any(feature = "telegram", feature = "bot-api"))]
pub(crate) use outgoing::ItemEvidence;
pub use outgoing::{Outgoing, slot};

pub const MAX_DATA_BYTES: usize = 1024 * 1024;
/// Resource limit for received data, independent of outgoing Telegram limits.
pub const MAX_RECEIVED_ITEMS: usize = 100;
/// Aggregate JSON size of optional typed observations, checked without allocating.
pub const MAX_OBSERVATION_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const MAX_OUTGOING_ITEMS: usize = 10;

pub(crate) fn valid_preview_dimensions(
    width: Option<u32>,
    height: Option<u32>,
    paired: bool,
) -> bool {
    width != Some(0) && height != Some(0) && (!paired || width.is_some() == height.is_some())
}

fn invalid(reason: &str) -> TransportError {
    TransportError::Invalid(reason.into())
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Purchase {
    pub buyer: UserId,
    /// Not a unique transaction ID. Multiple purchases can have the same payload.
    pub payload: String,
}
impl Purchase {
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.buyer.0 <= 0 || !(1..=128).contains(&self.payload.len()) {
            return Err(invalid("invalid paid-media buyer or payload"));
        }
        Ok(())
    }
}

/// Complete TL field or reserialized HTTP object, including unknown fields.
/// Original HTTP wire bytes remain in the envelope's raw update. This is inspection
/// data, not a sendable file reference or proof of payment.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Data {
    pub format: RawFormat,
    pub bytes: Bytes,
}
impl Data {
    pub fn validate(&self) -> Result<(), TransportError> {
        let min = match self.format {
            RawFormat::Mtproto { layer: 0 } => {
                return Err(invalid("missing paid-media schema layer"));
            }
            RawFormat::Mtproto { .. } => 4,
            RawFormat::BotApi => 2,
        };
        if !(min..=MAX_DATA_BYTES).contains(&self.bytes.len()) {
            return Err(invalid("paid-media data exceeds resource limits"));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Item {
    Preview {
        width: Option<u32>,
        height: Option<u32>,
        video_duration: Option<u32>,
        /// Native: boxed MessageExtendedMedia (including its thumbnail).
        /// HTTP: complete PaidMediaPreview object, including future fields.
        raw: Data,
    },
    Media {
        /// Native full media can have a constructor unknown to this abstraction.
        kind: Option<MediaKind>,
        /// Bounded file observations; absent on historical records or constructors
        /// outside the ordinary media model. This is not purchase evidence.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        observation: Option<Box<crate::received_media::Received>>,
        /// Native: boxed MessageMedia; HTTP: complete PaidMedia object. Includes
        /// file references/IDs, dimensions, thumbnails, attributes and companions.
        raw: Data,
    },
    /// Future HTTP variant; its purchase/access status is deliberately unknown.
    Unknown { raw: Data },
}
impl Item {
    pub fn observation(&self) -> Option<&crate::received_media::Received> {
        match self {
            Self::Media { observation, .. } => observation.as_deref(),
            _ => None,
        }
    }
    pub fn raw(&self) -> &Data {
        match self {
            Self::Preview { raw, .. } | Self::Media { raw, .. } | Self::Unknown { raw } => raw,
        }
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        self.raw().validate()?;
        if let Self::Media {
            kind,
            observation: Some(media),
            raw,
        } = self
        {
            media.validate().map_err(|e| invalid(&e.to_string()))?;
            if raw.format != media.raw.format
                || kind.is_some_and(|kind| kind != media.kind)
                || matches!(raw.format, RawFormat::Mtproto { .. }) && raw.bytes != media.raw.bytes
                || matches!(raw.format, RawFormat::BotApi) && kind.is_none()
            {
                return Err(invalid("paid-media observation does not match its item"));
            }
        }
        match self {
            Self::Preview {
                width, height, raw, ..
            } => {
                if !valid_preview_dimensions(
                    *width,
                    *height,
                    matches!(raw.format, RawFormat::Mtproto { .. }),
                ) {
                    return Err(invalid("invalid paid-media preview dimensions"));
                }
            }
            Self::Media {
                kind: Some(kind), ..
            } if !matches!(
                kind,
                MediaKind::Photo | MediaKind::Video | MediaKind::LivePhoto
            ) =>
            {
                return Err(invalid("invalid paid-media kind"));
            }
            Self::Unknown { raw } if raw.format != RawFormat::BotApi => {
                return Err(invalid("unknown paid-media variants require HTTP data"));
            }
            _ => {}
        }
        Ok(())
    }
}

struct Observations<'a>(&'a [Item]);

impl Serialize for Observations<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().filter_map(Item::observation))
    }
}

pub fn validate_items(items: &[Item]) -> Result<(), TransportError> {
    if !(1..=MAX_RECEIVED_ITEMS).contains(&items.len()) {
        return Err(invalid("invalid received paid-media item count"));
    }
    let mut bytes = 0usize;
    for item in items {
        item.validate()?;
        bytes = bytes.saturating_add(item.raw().bytes.len());
        if bytes > MAX_DATA_BYTES || item.raw().format != items[0].raw().format {
            return Err(invalid("paid-media items exceed bounds or mix protocols"));
        }
    }
    crate::codec::check_size(&Observations(items), MAX_OBSERVATION_BYTES)
        .map_err(|_| invalid("paid-media observations exceed resource limits"))?;
    Ok(())
}

fn validate_context(
    items: &[Item],
    bot: BotId,
    origin: Option<(Peer, MessageId)>,
) -> Result<(), TransportError> {
    if bot.0 <= 0
        || items
            .iter()
            .filter_map(Item::observation)
            .any(|m| m.bot != bot || m.origin.is_some_and(|source| Some(source) != origin))
    {
        return Err(invalid(
            "paid-media observations belong to another bot or message",
        ));
    }
    Ok(())
}

pub fn validate_items_for(
    items: &[Item],
    bot: BotId,
    origin: Option<(Peer, MessageId)>,
) -> Result<(), TransportError> {
    validate_items(items)?;
    validate_context(items, bot, origin)
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Received {
    /// Published price, never the amount of a confirmed charge. Received prices
    /// are not restricted to today's outgoing Bot API price ceiling.
    pub stars: u64,
    pub items: Vec<Item>,
}
impl Received {
    pub fn validate_for(
        &self,
        bot: BotId,
        origin: Option<(Peer, MessageId)>,
    ) -> Result<(), TransportError> {
        self.validate()?;
        validate_context(&self.items, bot, origin)
    }
    /// Validate the entire bundle and bot before yielding any credentials.
    /// Then create receipts on demand, preserving paid-item positions and
    /// separate Live Photo video slots. Previews and unknown items are skipped.
    /// These references prove neither purchase nor permission to redistribute.
    pub fn reusable(
        &self,
        bot: BotId,
    ) -> Result<impl Iterator<Item = MediaReceipt>, TransportError> {
        self.validate()?;
        if bot.0 <= 0 {
            return Err(invalid("invalid paid-media observation bot"));
        }
        if self
            .items
            .iter()
            .filter_map(Item::observation)
            .any(|media| media.bot != bot)
        {
            return Err(invalid("paid-media observation belongs to another bot"));
        }
        Ok(self
            .items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| Some((index, item.observation()?)))
            .flat_map(|(index, media)| {
                media.reusable_validated().map(move |mut receipt| {
                    receipt.slot.attachment = Some(slot(index));
                    receipt
                })
            }))
    }
    pub fn validate(&self) -> Result<(), TransportError> {
        if self.stars == 0 || self.stars > i64::MAX as u64 {
            return Err(invalid("invalid paid-media price"));
        }
        validate_items(&self.items)
    }
}

macro_rules! redacted {
    ($($ty:ty),+ $(,)?) => {$ (
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($ty), "([redacted])"))
            }
        }
    )+};
}
redacted!(Purchase, Data, Item, Received);
