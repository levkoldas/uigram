//! Observed account colors and emoji statuses. Palette IDs are distinct from
//! RGB colors; observations neither grant edit rights nor fetch emoji artwork.
use crate::{reaction::CustomEmojiId, receipt::Protocol, transport::TransportError};
use serde::{Deserialize, Serialize};

pub const MAX_PALETTE_COLORS: usize = 3;
pub(crate) fn invalid() -> TransportError {
    TransportError::Invalid("invalid account appearance observation".into())
}
fn emoji(id: &CustomEmojiId, protocol: Protocol) -> Result<(), TransportError> {
    crate::sticker::validate_emoji_id(id, protocol).map_err(|_| invalid())
}
fn rgb(value: u32) -> bool {
    value <= 0x00ff_ffff
}
fn strip(colors: &[u32]) -> bool {
    (1..=MAX_PALETTE_COLORS).contains(&colors.len()) && colors.iter().all(|v| rgb(*v))
}
fn expiry(until: Option<u64>, protocol: Protocol) -> bool {
    protocol != Protocol::Native || until.is_none_or(|v| v <= i32::MAX as u64)
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectiblePalette {
    /// Native opaque signed ID, separate from the regular gift's catalog ID.
    pub collectible_id: i64,
    pub gift_emoji: CustomEmojiId,
    pub background_emoji: CustomEmojiId,
    pub accent: u32,
    /// One to three RGB24 colors, in server order.
    pub colors: Vec<u32>,
    pub dark_accent: Option<u32>,
    /// Omission is preserved; no light-mode fallback is written into the model.
    pub dark_colors: Option<Vec<u32>>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Palette {
    Standard {
        /// Server palette ID, not RGB24. Omitted native ID means server default.
        id: Option<u32>,
        background_emoji: Option<CustomEmojiId>,
    },
    Collectible(Box<CollectiblePalette>),
}
impl Palette {
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        match self {
            Self::Standard {
                id,
                background_emoji,
            } => {
                if protocol == Protocol::Native && id.is_some_and(|v| v > i32::MAX as u32) {
                    return Err(invalid());
                }
                if let Some(id) = background_emoji {
                    emoji(id, protocol)?;
                }
            }
            Self::Collectible(v) => {
                if protocol != Protocol::Native
                    || v.collectible_id == 0
                    || !rgb(v.accent)
                    || !strip(&v.colors)
                    || v.dark_accent.is_some_and(|c| !rgb(c))
                    || v.dark_colors.as_ref().is_some_and(|c| !strip(c))
                {
                    return Err(invalid());
                }
                emoji(&v.gift_emoji, protocol)?;
                emoji(&v.background_emoji, protocol)?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectibleStatus {
    pub collectible_id: i64,
    pub emoji: CustomEmojiId,
    pub title: String,
    pub slug: String,
    pub pattern_emoji: CustomEmojiId,
    pub colors: super::theme::Colors,
    pub until: Option<u64>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EmojiStatus {
    /// Explicit native empty constructor, distinct from an omitted status.
    Empty,
    Emoji {
        emoji: CustomEmojiId,
        until: Option<u64>,
    },
    Collectible(Box<CollectibleStatus>),
}
impl EmojiStatus {
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        match self {
            Self::Empty if protocol == Protocol::Native => {}
            Self::Emoji { emoji: id, until } => {
                emoji(id, protocol)?;
                if !expiry(*until, protocol) {
                    return Err(invalid());
                }
            }
            Self::Collectible(v) => {
                if protocol != Protocol::Native
                    || v.collectible_id == 0
                    || v.title.len() > super::account::MAX_TEXT_BYTES
                    || v.slug.is_empty()
                    || v.slug.len() > crate::gift::MAX_NAME_BYTES
                    || v.slug.chars().any(char::is_control)
                    || ![
                        v.colors.center,
                        v.colors.edge,
                        v.colors.pattern,
                        v.colors.text,
                    ]
                    .into_iter()
                    .all(rgb)
                    || !expiry(v.until, protocol)
                {
                    return Err(invalid());
                }
                emoji(&v.emoji, protocol)?;
                emoji(&v.pattern_emoji, protocol)?;
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Appearance {
    pub name_color: Option<Palette>,
    pub profile_color: Option<Palette>,
    pub emoji_status: Option<EmojiStatus>,
}
impl Appearance {
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        for palette in [&self.name_color, &self.profile_color]
            .into_iter()
            .flatten()
        {
            palette.validate(protocol)?;
        }
        if let Some(status) = &self.emoji_status {
            status.validate(protocol)?;
        }
        Ok(())
    }
    #[cfg(any(feature = "telegram", feature = "bot-api"))]
    pub(crate) fn observed(self) -> Option<Self> {
        (self.name_color.is_some() || self.profile_color.is_some() || self.emoji_status.is_some())
            .then_some(self)
    }
}

macro_rules! redacted {
    ($($ty:ty),* $(,)?) => { $(impl std::fmt::Debug for $ty {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct(stringify!($ty)).finish_non_exhaustive()
        }
    })* };
}
redacted!(
    CollectiblePalette,
    Palette,
    CollectibleStatus,
    EmojiStatus,
    Appearance
);
