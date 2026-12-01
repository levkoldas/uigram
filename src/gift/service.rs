//! Gift-related observations normalized from Telegram service messages.

use super::{Gift, GiftText, Price, invalid, peer, raw_valid, text};
use crate::{
    model::{BotId, MessageId, Peer},
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};

/// Native receiver and channel saved ID share a schema flag. Neither is the
/// outer service-message actor, a user message ID, or proof of mutation access.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receiver {
    pub peer: Peer,
    pub saved_id: i64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeRegular {
    pub name_hidden: bool,
    pub saved: bool,
    pub converted: bool,
    pub upgraded: bool,
    pub refunded: bool,
    pub can_upgrade: bool,
    pub prepaid_upgrade: bool,
    pub upgrade_separate: bool,
    pub auction_acquired: bool,
    pub message: Option<GiftText>,
    pub convert_stars: Option<u64>,
    pub upgrade_message_id: Option<MessageId>,
    pub upgrade_stars: Option<u64>,
    pub sender: Option<Peer>,
    pub receiver: Option<Receiver>,
    pub prepaid_upgrade_hash: Option<String>,
    pub gift_message_id: Option<MessageId>,
    /// Auction assignment target, which can differ from the bidder and receiver.
    pub assigned_to: Option<Peer>,
    pub gift_number: Option<u32>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeUnique {
    pub upgrade: bool,
    pub transferred: bool,
    pub saved: bool,
    pub refunded: bool,
    pub prepaid_upgrade: bool,
    pub assigned: bool,
    pub from_offer: bool,
    pub craft: bool,
    pub name_hidden: bool,
    pub can_export_at: Option<u64>,
    pub transfer_stars: Option<u64>,
    pub sender: Option<Peer>,
    pub receiver: Option<Receiver>,
    pub resale_amount: Option<Price>,
    pub can_transfer_at: Option<u64>,
    pub can_resell_at: Option<u64>,
    pub drop_original_details_stars: Option<u64>,
    pub can_craft_at: Option<u64>,
    pub message: Option<GiftText>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpRegular {
    /// The outer HTTP field was gift_upgrade_sent, rather than gift.
    pub upgrade_sent: bool,
    pub owned_gift_id: Option<String>,
    pub convert_star_count: Option<u64>,
    pub prepaid_upgrade_star_count: Option<u64>,
    pub is_upgrade_separate: Option<bool>,
    pub can_be_upgraded: Option<bool>,
    pub message: Option<GiftText>,
    pub is_private: Option<bool>,
    pub unique_gift_number: Option<u32>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Origin {
    Upgrade,
    Transfer,
    Resale,
    GiftedUpgrade,
    Offer,
    Unknown(String),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpUnique {
    pub origin: Origin,
    pub message: Option<GiftText>,
    pub is_private: Option<bool>,
    /// XTR means Stars; TON means nanograms. Unknown and absent units stay so.
    pub last_resale_currency: Option<String>,
    pub last_resale_amount: Option<u64>,
    pub owned_gift_id: Option<String>,
    pub transfer_star_count: Option<u64>,
    pub next_transfer_date: Option<u64>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    NativeRegular(NativeRegular),
    NativeUnique(NativeUnique),
    NativeOffer {
        accepted: bool,
        declined: bool,
        price: Price,
        expires_at: u64,
    },
    NativeOfferDeclined {
        expired: bool,
        price: Price,
    },
    HttpRegular(HttpRegular),
    HttpUnique(HttpUnique),
}
impl Kind {
    pub fn protocol(&self) -> Protocol {
        match self {
            Self::HttpRegular(_) | Self::HttpUnique(_) => Protocol::BotApi,
            _ => Protocol::Native,
        }
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Change {
    pub bot: BotId,
    pub gift: Gift,
    pub kind: Kind,
    /// Bounded native action or HTTP service payload. The envelope retains the
    /// original complete update; HTTP's inner payload is JSON re-encoded.
    pub raw: RawResponse,
}
fn price(v: &Price) -> Result<(), TransportError> {
    if let Price::Stars(a) = v {
        a.validate()?;
        if a.units < 0 || a.nanos < 0 {
            return Err(invalid());
        }
    }
    Ok(())
}
fn parties(sender: Option<Peer>, receiver: &Option<Receiver>) -> Result<(), TransportError> {
    if sender.is_some_and(|v| !peer(v)) || receiver.as_ref().is_some_and(|v| !peer(v.peer)) {
        return Err(invalid());
    }
    Ok(())
}
impl Change {
    pub fn protocol(&self) -> Protocol {
        self.kind.protocol()
    }
    pub fn validate(&self, bot: BotId) -> Result<(), TransportError> {
        let protocol = self.protocol();
        if self.bot != bot || bot.0 <= 0 || !raw_valid(&self.raw, protocol) {
            return Err(invalid());
        }
        self.gift.validate(bot, protocol)?;
        if matches!(self.kind, Kind::HttpRegular(_)) && !matches!(self.gift, Gift::Regular(_))
            || matches!(self.kind, Kind::HttpUnique(_)) && !matches!(self.gift, Gift::Unique(_))
        {
            return Err(invalid());
        }
        let message = match &self.kind {
            Kind::NativeRegular(v) => {
                parties(v.sender, &v.receiver)?;
                if v.upgraded != v.upgrade_message_id.is_some()
                    || [v.upgrade_message_id, v.gift_message_id]
                        .iter()
                        .flatten()
                        .any(|v| v.0 <= 0)
                    || v.assigned_to.is_some_and(|v| !peer(v))
                    || v.prepaid_upgrade_hash
                        .as_ref()
                        .is_some_and(|v| !text(v, false))
                {
                    return Err(invalid());
                }
                &v.message
            }
            Kind::NativeUnique(v) => {
                parties(v.sender, &v.receiver)?;
                if let Some(v) = &v.resale_amount {
                    price(v)?;
                }
                &v.message
            }
            Kind::NativeOffer { price: v, .. } | Kind::NativeOfferDeclined { price: v, .. } => {
                price(v)?;
                return Ok(());
            }
            Kind::HttpRegular(v) => {
                if v.owned_gift_id.as_ref().is_some_and(|v| !text(v, false)) {
                    return Err(invalid());
                }
                &v.message
            }
            Kind::HttpUnique(v) => {
                if matches!(&v.origin, Origin::Unknown(s) if !text(s,false))
                    || v.owned_gift_id.as_ref().is_some_and(|v| !text(v, false))
                    || v.last_resale_currency
                        .as_ref()
                        .is_some_and(|v| !text(v, false))
                {
                    return Err(invalid());
                }
                &v.message
            }
        };
        if let Some(message) = message {
            message.validate(protocol)?;
        }
        Ok(())
    }
}
crate::stars::redacted!(
    Receiver,
    NativeRegular,
    NativeUnique,
    HttpRegular,
    Origin,
    HttpUnique,
    Kind,
    Change
);
