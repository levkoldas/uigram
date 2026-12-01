use super::*;
use crate::{
    model::{MessageId, UserId},
    sticker::Sticker,
};

/// Native longs are opaque bit patterns, not positive peer identifiers.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Id {
    Native(i64),
    Http(String),
}
impl Id {
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        match (self, protocol) {
            (Self::Native(_), Protocol::Native) => Ok(()),
            (Self::Http(v), Protocol::BotApi) if text(v, false) => Ok(()),
            _ => Err(invalid()),
        }
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub enum Visual {
    Sticker(Box<Sticker>),
    /// A native documentEmpty preserves its identifier without inventing a file.
    Unavailable {
        id: i64,
    },
}
impl Visual {
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        match self {
            Self::Sticker(sticker) => sticker.validate(bot, protocol),
            Self::Unavailable { .. } if protocol == Protocol::Native => Ok(()),
            _ => Err(invalid()),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Background {
    pub center: u32,
    pub edge: u32,
    pub text: u32,
}
impl Background {
    fn validate(&self) -> Result<(), TransportError> {
        if [self.center, self.edge, self.text]
            .iter()
            .any(|c| *c > 0xffffff)
        {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Availability {
    pub total: u32,
    pub remaining: u32,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Auction {
    pub slug: String,
    pub gifts_per_round: u32,
    pub start_date: u64,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeRegular {
    pub title: Option<String>,
    pub birthday: bool,
    pub peer_color_available: bool,
    /// Presence retains the native limited flag and its two associated counts.
    pub availability: Option<Availability>,
    pub personal_availability: Option<Availability>,
    /// Presence retains sold_out and its first/last sale timestamps.
    pub sale_dates: Option<(u64, u64)>,
    /// Count offered for resale and minimum resale price in Stars.
    pub resale: Option<(u64, u64)>,
    pub convert_stars: u64,
    pub locked_until_date: Option<u64>,
    pub auction: Option<Auction>,
    pub upgrade_variants: Option<u32>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpRegular {
    pub has_colors: Option<bool>,
    pub total_count: Option<u32>,
    pub remaining_count: Option<u32>,
    pub personal_total_count: Option<u32>,
    pub personal_remaining_count: Option<u32>,
    pub unique_gift_variant_count: Option<u32>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RegularDetails {
    Native(NativeRegular),
    Http(HttpRegular),
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Regular {
    pub id: Id,
    pub sticker: Visual,
    pub star_count: u64,
    pub upgrade_star_count: Option<u64>,
    pub is_premium: bool,
    pub background: Option<Background>,
    pub publisher: Option<Peer>,
    pub details: RegularDetails,
}
impl Regular {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.id.validate(protocol)?;
        self.sticker.validate(bot, protocol)?;
        if self.publisher.is_some_and(|v| !peer(v)) {
            return Err(invalid());
        }
        if let Some(v) = &self.background {
            v.validate()?;
        }
        match (&self.details, protocol) {
            (RegularDetails::Native(v), Protocol::Native) => {
                if v.title.as_ref().is_some_and(|v| !text(v, true))
                    || v.auction.as_ref().is_some_and(|v| !text(&v.slug, false))
                {
                    return Err(invalid());
                }
            }
            (RegularDetails::Http(_), Protocol::BotApi) => {}
            _ => return Err(invalid()),
        }
        Ok(())
    }
}

/// Categorical crafted-model rarity and ordinary per-mille rarity are separate.
/// Unknown HTTP rarity names remain available to the caller.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rarity {
    pub per_mille: Option<u16>,
    pub kind: Option<String>,
}
impl Rarity {
    fn validate(&self) -> Result<(), TransportError> {
        if self.per_mille.is_some_and(|v| v > 1000)
            || self.kind.as_ref().is_some_and(|v| !text(v, false))
            || (self.per_mille.is_none() && self.kind.is_none())
        {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GiftText {
    pub text: String,
    /// Native TextWithEntities or an HTTP MessageEntity array. Retains future
    /// entity kinds without claiming compatibility with outbound entity types.
    pub entities: Option<RawResponse>,
}
impl GiftText {
    pub(super) fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        if !text(&self.text, true)
            || self
                .entities
                .as_ref()
                .is_some_and(|v| !raw_valid(v, protocol))
            || (protocol == Protocol::Native && self.entities.is_none())
        {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub enum Attribute {
    Model {
        name: String,
        sticker: Visual,
        rarity: Rarity,
        crafted: Option<bool>,
    },
    Pattern {
        name: String,
        sticker: Visual,
        rarity: Rarity,
    },
    Backdrop {
        name: String,
        id: Option<i32>,
        colors: Background,
        pattern_color: u32,
        rarity: Rarity,
    },
    OriginalDetails {
        sender: Option<Peer>,
        recipient: Peer,
        date: u64,
        message: Option<GiftText>,
    },
}
impl Attribute {
    fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        match self {
            Self::Model {
                name,
                sticker,
                rarity,
                crafted,
            } => {
                if !text(name, true) || (protocol == Protocol::Native) != crafted.is_some() {
                    return Err(invalid());
                }
                sticker.validate(bot, protocol)?;
                rarity.validate()?;
            }
            Self::Pattern {
                name,
                sticker,
                rarity,
            } => {
                if !text(name, true) {
                    return Err(invalid());
                }
                sticker.validate(bot, protocol)?;
                rarity.validate()?;
            }
            Self::Backdrop {
                name,
                id,
                colors,
                pattern_color,
                rarity,
            } => {
                if !text(name, true)
                    || *pattern_color > 0xffffff
                    || (protocol == Protocol::Native) != id.is_some()
                {
                    return Err(invalid());
                }
                colors.validate()?;
                rarity.validate()?;
            }
            Self::OriginalDetails {
                sender,
                recipient,
                message,
                ..
            } => {
                if protocol != Protocol::Native
                    || !peer(*recipient)
                    || sender.is_some_and(|v| !peer(v))
                {
                    return Err(invalid());
                }
                if let Some(v) = message {
                    v.validate(protocol)?;
                }
            }
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Price {
    Stars(crate::stars::Amount),
    /// TON nanograms, not Stars or floating point TON.
    Ton(u64),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValueEstimate {
    pub amount: u64,
    pub currency: String,
    pub usd_amount: u64,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeUnique {
    pub id: i64,
    pub owner: Option<Peer>,
    pub owner_name: Option<String>,
    pub owner_address: Option<String>,
    pub gift_address: Option<String>,
    pub availability_issued: u32,
    pub availability_total: u32,
    pub resale_ton_only: bool,
    pub theme_available: bool,
    pub burned: bool,
    pub crafted: bool,
    pub resale_prices: Option<Vec<Price>>,
    pub value: Option<ValueEstimate>,
    pub theme_peer: Option<Peer>,
    /// Native PeerColor, including collectible palettes, retained without loss.
    pub peer_color: Option<RawResponse>,
    /// Host is independent of owner and of the queried inventory target.
    pub host: Option<Peer>,
    pub offer_min_stars: Option<u32>,
    pub craft_chance_per_mille: Option<u16>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Colors {
    pub model_custom_emoji_id: String,
    pub symbol_custom_emoji_id: String,
    pub light_theme_main_color: u32,
    pub light_theme_other_colors: Vec<u32>,
    pub dark_theme_main_color: u32,
    pub dark_theme_other_colors: Vec<u32>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpUnique {
    pub is_burned: Option<bool>,
    pub is_from_blockchain: Option<bool>,
    pub colors: Option<Colors>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UniqueDetails {
    Native(Box<NativeUnique>),
    Http(HttpUnique),
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Unique {
    /// The underlying regular gift ID, not the native unique instance ID.
    pub base_id: Id,
    /// Native title / HTTP base_name.
    pub title: String,
    /// Native slug / HTTP name.
    pub name: String,
    pub number: u32,
    pub attributes: Vec<Attribute>,
    pub is_premium: bool,
    pub publisher: Option<Peer>,
    pub details: UniqueDetails,
}
impl Unique {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        self.base_id.validate(protocol)?;
        if !text(&self.title, true)
            || !text(&self.name, false)
            || self.attributes.len() > MAX_ATTRIBUTES
            || self.publisher.is_some_and(|v| !peer(v))
        {
            return Err(invalid());
        }
        for attribute in &self.attributes {
            attribute.validate(bot, protocol)?;
        }
        match (&self.details, protocol) {
            (UniqueDetails::Native(v), Protocol::Native) => {
                if [v.owner, v.host, v.theme_peer]
                    .iter()
                    .flatten()
                    .any(|v| !peer(*v))
                    || [&v.owner_name, &v.owner_address, &v.gift_address]
                        .iter()
                        .filter_map(|s| s.as_ref())
                        .any(|v| !text(v, true))
                    || v.peer_color
                        .as_ref()
                        .is_some_and(|v| !raw_valid(v, protocol))
                    || v.value.as_ref().is_some_and(|v| !text(&v.currency, false))
                    || v.craft_chance_per_mille.is_some_and(|v| v > 1000)
                {
                    return Err(invalid());
                }
                if let Some(prices) = &v.resale_prices {
                    if prices.len() > 16 {
                        return Err(invalid());
                    }
                    for price in prices {
                        if let Price::Stars(amount) = price {
                            amount.validate()?;
                            if amount.units < 0 || amount.nanos < 0 {
                                return Err(invalid());
                            }
                        }
                    }
                }
            }
            (UniqueDetails::Http(v), Protocol::BotApi) => {
                if self.attributes.len() != 3
                    || !matches!(
                        &self.attributes[..],
                        [
                            Attribute::Model { .. },
                            Attribute::Pattern { .. },
                            Attribute::Backdrop { .. }
                        ]
                    )
                {
                    return Err(invalid());
                }
                if let Some(c) = &v.colors
                    && (!text(&c.model_custom_emoji_id, false)
                        || !text(&c.symbol_custom_emoji_id, false)
                        || !(1..=3).contains(&c.light_theme_other_colors.len())
                        || !(1..=3).contains(&c.dark_theme_other_colors.len())
                        || [c.light_theme_main_color, c.dark_theme_main_color]
                            .iter()
                            .chain(&c.light_theme_other_colors)
                            .chain(&c.dark_theme_other_colors)
                            .any(|v| *v > 0xffffff))
                {
                    return Err(invalid());
                }
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub enum Gift {
    Regular(Box<Regular>),
    Unique(Box<Unique>),
}
impl Gift {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        match self {
            Self::Regular(v) => v.validate(bot, protocol),
            Self::Unique(v) => v.validate(bot, protocol),
        }
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeOwned {
    pub gift: Gift,
    pub name_hidden: bool,
    pub unsaved: bool,
    pub refunded: bool,
    pub can_upgrade: bool,
    pub pinned_to_top: bool,
    pub upgrade_separate: bool,
    pub sender: Option<Peer>,
    pub date: u64,
    pub message: Option<GiftText>,
    /// Native user-gift reference, independent of a channel saved ID.
    pub message_id: Option<MessageId>,
    pub saved_id: Option<i64>,
    pub convert_stars: Option<u64>,
    pub upgrade_stars: Option<u64>,
    pub can_export_at: Option<u64>,
    pub transfer_stars: Option<u64>,
    pub can_transfer_at: Option<u64>,
    pub can_resell_at: Option<u64>,
    pub collection_ids: Option<Vec<i32>>,
    pub prepaid_upgrade_hash: Option<String>,
    pub drop_original_details_stars: Option<u64>,
    pub gift_number: Option<u32>,
    pub can_craft_at: Option<u64>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpOwnership {
    pub owned_gift_id: Option<String>,
    pub sender: Option<UserId>,
    pub send_date: u64,
    pub is_saved: Option<bool>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpOwnedRegular {
    pub gift: Regular,
    pub ownership: HttpOwnership,
    pub message: Option<GiftText>,
    pub is_private: Option<bool>,
    pub can_be_upgraded: Option<bool>,
    pub was_refunded: Option<bool>,
    pub convert_star_count: Option<u64>,
    pub prepaid_upgrade_star_count: Option<u64>,
    pub is_upgrade_separate: Option<bool>,
    pub unique_gift_number: Option<u32>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpOwnedUnique {
    pub gift: Unique,
    pub ownership: HttpOwnership,
    pub can_be_transferred: Option<bool>,
    pub transfer_star_count: Option<u64>,
    pub next_transfer_date: Option<u64>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub enum OwnedGift {
    Native(Box<NativeOwned>),
    HttpRegular(Box<HttpOwnedRegular>),
    HttpUnique(Box<HttpOwnedUnique>),
    /// A future HTTP kind is observable but never a usable mutation selector.
    UnknownHttp {
        kind: String,
        raw: RawResponse,
    },
}
impl OwnedGift {
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        let ownership = match (self, protocol) {
            (Self::Native(v), Protocol::Native) => {
                v.gift.validate(bot, protocol)?;
                if v.sender.is_some_and(|v| !peer(v))
                    || v.message_id.is_some_and(|v| v.0 <= 0)
                    || v.collection_ids.as_ref().is_some_and(|v| v.len() > 1024)
                    || v.prepaid_upgrade_hash
                        .as_ref()
                        .is_some_and(|v| !text(v, false))
                {
                    return Err(invalid());
                }
                if let Some(message) = &v.message {
                    message.validate(protocol)?;
                }
                None
            }
            (Self::HttpRegular(v), Protocol::BotApi) => {
                v.gift.validate(bot, protocol)?;
                if let Some(message) = &v.message {
                    message.validate(protocol)?;
                }
                Some(&v.ownership)
            }
            (Self::HttpUnique(v), Protocol::BotApi) => {
                v.gift.validate(bot, protocol)?;
                Some(&v.ownership)
            }
            (Self::UnknownHttp { kind, raw }, Protocol::BotApi) => {
                if !text(kind, false)
                    || matches!(kind.as_str(), "regular" | "unique")
                    || !raw_valid(raw, protocol)
                {
                    return Err(invalid());
                }
                None
            }
            _ => return Err(invalid()),
        };
        if let Some(v) = ownership
            && (v.sender.is_some_and(|v| v.0 <= 0)
                || v.owned_gift_id.as_ref().is_some_and(|v| !text(v, false)))
        {
            return Err(invalid());
        }
        Ok(())
    }
}
crate::stars::redacted!(
    Id,
    Visual,
    Auction,
    NativeRegular,
    RegularDetails,
    Regular,
    Rarity,
    GiftText,
    Attribute,
    ValueEstimate,
    NativeUnique,
    Colors,
    HttpUnique,
    UniqueDetails,
    Unique,
    Gift,
    NativeOwned,
    HttpOwnership,
    HttpOwnedRegular,
    HttpOwnedUnique,
    OwnedGift
);
