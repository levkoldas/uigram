//! Observed TON wallet cards and transfer service messages; never a payment authorization.
use crate::{
    event::RawFormat,
    gift::Unique,
    model::BotId,
    receipt::Protocol,
    story::Position,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

pub const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_STICKERS: usize = 64;
pub const MAX_ATTRIBUTES: usize = 256;
pub const MAX_TEXT_BYTES: usize = 64 * 1024;
pub(crate) fn invalid() -> TransportError {
    TransportError::Invalid("invalid wallet observation".into())
}
fn text(s: &str, limit: usize, empty: bool) -> bool {
    (empty || !s.is_empty()) && s.len() <= limit
}
fn decimal(s: &str, signed: bool) -> bool {
    let digits = if signed {
        s.strip_prefix('-').unwrap_or(s)
    } else {
        s
    };
    !digits.is_empty() && s.len() <= 128 && digits.bytes().all(|b| b.is_ascii_digit())
}
fn raw_valid(raw: &RawResponse, protocol: Protocol) -> bool {
    !raw.bytes.is_empty()
        && raw.bytes.len() <= MAX_RESPONSE_BYTES
        && matches!(
            (&raw.format, protocol),
            (RawFormat::Mtproto { layer: 1.. }, Protocol::Native)
                | (RawFormat::BotApi, Protocol::BotApi)
        )
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attribute {
    pub trait_type: String,
    pub value: String,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeNft {
    pub owner_address: String,
    /// Complete native WebDocuments, including URL, MIME type, size and attributes.
    pub image: Option<RawResponse>,
    pub image_small: Option<RawResponse>,
    pub content_url: Option<RawResponse>,
    pub lottie: Option<RawResponse>,
    /// Original `DataJSON` object, retained without interpreting its fields.
    pub extra_json: Option<String>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Nft {
    pub address: String,
    pub collection_address: Option<String>,
    /// Exact decimal index; never converted through floating point.
    pub index: String,
    /// Native omissions stay absent; HTTP supplies these strings, possibly empty.
    pub name: Option<String>,
    pub description: Option<String>,
    pub attributes: Option<Vec<Attribute>>,
    pub gift: Option<Box<Unique>>,
    pub native: Option<NativeNft>,
}
impl Nft {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0
            || !text(&self.address, 256, false)
            || !decimal(&self.index, false)
            || self
                .collection_address
                .as_ref()
                .is_some_and(|v| !text(v, 256, false))
            || [&self.name, &self.description]
                .into_iter()
                .flatten()
                .any(|v| !text(v, MAX_TEXT_BYTES, true))
            || (self.native.is_some() != (protocol == Protocol::Native))
            || (protocol == Protocol::BotApi && (self.name.is_none() || self.description.is_none()))
            || self.attributes.as_ref().is_some_and(|v| {
                v.len() > MAX_ATTRIBUTES
                    || v.iter().any(|a| {
                        !text(&a.trait_type, MAX_TEXT_BYTES, true)
                            || !text(&a.value, MAX_TEXT_BYTES, true)
                    })
            })
        {
            return Err(invalid());
        }
        if let Some(gift) = &self.gift {
            gift.validate(bot, protocol)?;
        }
        if let Some(native) = &self.native
            && (!text(&native.owner_address, 256, true)
                || [
                    &native.image,
                    &native.image_small,
                    &native.content_url,
                    &native.lottie,
                ]
                .into_iter()
                .flatten()
                .any(|v| !raw_valid(v, protocol))
                || native.extra_json.as_ref().is_some_and(|v| {
                    if v.len() > MAX_TEXT_BYTES {
                        return true;
                    }
                    let object = v.trim_start_matches([' ', '\r', '\n', '\t']);
                    !object.starts_with('{') || serde_json::from_str::<&RawValue>(object).is_err()
                }))
        {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CardSticker {
    pub position: Position,
    /// Native optional-radius presence; HTTP always provides the radius value.
    pub native_corner_radius_present: Option<bool>,
    pub nft: Nft,
}
impl CardSticker {
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.position.validate()?;
        if self.native_corner_radius_present.is_some() != (protocol == Protocol::Native)
            || (self.native_corner_radius_present == Some(false)
                && self.position.corner_radius_percentage != 0.0)
        {
            return Err(invalid());
        }
        self.nft.validate(bot, protocol)
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub enum CardData {
    Native {
        stickers: Option<Vec<CardSticker>>,
        /// Independently supplied by native TL, not a reference into `stickers`.
        background: Option<Box<Nft>>,
    },
    Http {
        stickers: Vec<CardSticker>,
        /// Bot API address referencing one of the card's sticker NFTs.
        background_address: Option<String>,
    },
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CardDetails {
    pub bot: BotId,
    pub data: CardData,
    /// Complete native wallet.Card or HTTP TonWalletCard object.
    pub raw: RawResponse,
}
impl CardDetails {
    pub fn protocol(&self) -> Protocol {
        match self.data {
            CardData::Native { .. } => Protocol::Native,
            CardData::Http { .. } => Protocol::BotApi,
        }
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if bot.0 <= 0
            || self.bot != bot
            || self.protocol() != protocol
            || !raw_valid(&self.raw, protocol)
        {
            return Err(invalid());
        }
        let (stickers, background_address) = match &self.data {
            CardData::Native {
                stickers,
                background,
            } => {
                if let Some(background) = background {
                    background.validate(bot, protocol)?;
                }
                (stickers.as_deref().unwrap_or(&[]), None)
            }
            CardData::Http {
                stickers,
                background_address,
            } => (stickers.as_slice(), background_address.as_deref()),
        };
        if stickers.len() > MAX_STICKERS
            || background_address.is_some_and(|address| {
                !text(address, 256, false)
                    || !stickers
                        .iter()
                        .any(|sticker| sticker.nft.address == address)
            })
        {
            return Err(invalid());
        }
        for sticker in stickers {
            sticker.validate(bot, protocol)?;
        }
        Ok(())
    }
}
/// Shared by profile observations and widget queries. Older widget snapshots
/// contain only address/amount; absent details do not mean an undecorated card.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Card {
    pub address: String,
    pub amount: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Box<CardDetails>>,
}
impl Card {
    pub fn validate(&self) -> Result<(), TransportError> {
        self.validate_fields()?;
        if let Some(details) = &self.details {
            details.validate(details.bot, details.protocol())?;
        }
        Ok(())
    }
    pub fn validate_for(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.validate_fields()?;
        if bot.0 <= 0 {
            return Err(invalid());
        }
        if let Some(details) = &self.details {
            details.validate(bot, protocol)?;
        }
        Ok(())
    }

    fn validate_fields(&self) -> Result<(), TransportError> {
        if !text(&self.address, 256, false) || !decimal(&self.amount, false) {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Comment {
    Native {
        text: Option<String>,
        encrypted: bool,
    },
    /// HTTP omits encrypted comments. Omission supplies no plaintext or ciphertext.
    Http { plain_text: Option<String> },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Transfer {
    pub bot: BotId,
    /// May be empty before the transfer is sent; an empty string is not a transaction identity.
    pub transaction_id: String,
    pub peer_address: String,
    /// Exact signed decimal smallest-unit amount; negative denotes an outgoing transfer.
    /// This is independent of the outer Telegram message's outgoing flag.
    pub amount: String,
    pub comment: Comment,
    pub raw: RawResponse,
}
impl Transfer {
    pub fn protocol(&self) -> Protocol {
        match self.comment {
            Comment::Native { .. } => Protocol::Native,
            Comment::Http { .. } => Protocol::BotApi,
        }
    }
    pub fn validate(&self, bot: BotId) -> Result<(), TransportError> {
        let comment = match &self.comment {
            Comment::Native { text, .. } => text,
            Comment::Http { plain_text } => plain_text,
        };
        if bot.0 <= 0
            || self.bot != bot
            || !text(&self.transaction_id, 4096, true)
            || !text(&self.peer_address, 256, false)
            || !decimal(&self.amount, true)
            || comment
                .as_ref()
                .is_some_and(|v| !text(v, MAX_TEXT_BYTES, true))
            || !raw_valid(&self.raw, self.protocol())
        {
            return Err(invalid());
        }
        Ok(())
    }
}
crate::stars::redacted!(
    Attribute,
    NativeNft,
    Nft,
    CardSticker,
    CardData,
    CardDetails,
    Card,
    Comment,
    Transfer
);
