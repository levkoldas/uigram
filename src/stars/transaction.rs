use super::{Direction, MAX_RESPONSE_BYTES, invalid, redacted, text};
use crate::{
    codec::json_values_equal,
    model::{MessageId, Peer, UserId},
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Exact signed Stars amount. `units` truncates toward zero and `nanos` has the
/// same sign, except when units is zero. No floating-point money is used.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Amount {
    pub units: i64,
    pub nanos: i32,
}
impl Amount {
    const NANOS_PER_STAR: i32 = 1_000_000_000;

    /// Canonicalize signed parts without losing fractional Stars or overflowing
    /// at i64 boundaries. The original wire representation remains in `raw`.
    pub fn from_parts(units: i64, nanos: i32) -> Result<Self, TransportError> {
        if nanos.unsigned_abs() >= Self::NANOS_PER_STAR as u32 {
            return Err(invalid());
        }
        // With a subunit remainder, opposite signs need exactly one
        // adjustment toward zero. Neither integer bound can overflow.
        let (units, nanos) = if units > 0 && nanos < 0 {
            (units - 1, nanos + Self::NANOS_PER_STAR)
        } else if units < 0 && nanos > 0 {
            (units + 1, nanos - Self::NANOS_PER_STAR)
        } else {
            (units, nanos)
        };
        Ok(Self { units, nanos })
    }
    pub fn total_nanos(self) -> i128 {
        i128::from(self.units) * i128::from(Self::NANOS_PER_STAR) + i128::from(self.nanos)
    }
    pub fn validate(self) -> Result<(), TransportError> {
        if self.nanos.unsigned_abs() >= Self::NANOS_PER_STAR as u32
            || (self.units > 0 && self.nanos < 0)
            || (self.units < 0 && self.nanos > 0)
        {
            return Err(invalid());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeFlags {
    pub refund: bool,
    pub pending: bool,
    pub failed: bool,
    pub gift: bool,
    pub reaction: bool,
    pub stargift_upgrade: bool,
    pub business_transfer: bool,
    pub stargift_resale: bool,
    pub posts_search: bool,
    pub stargift_prepaid_upgrade: bool,
    pub stargift_drop_original_details: bool,
    pub phonegroup_message: bool,
    pub stargift_auction_bid: bool,
    pub offer: bool,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum NativePeer {
    Unsupported,
    AppStore,
    PlayMarket,
    PremiumBot,
    Fragment,
    Peer(Peer),
    Ads,
    Api,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WithdrawalReceipt {
    pub date: i64,
    pub url: String,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeAffiliate {
    pub peer: Peer,
    pub amount: Amount,
}
/// Identity projected by the native adapter from the retained StarGift bytes.
/// Regular catalog IDs and unique instance IDs are separate namespaces.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum GiftIdentity {
    Regular { id: i64 },
    Unique { id: i64, gift_id: i64 },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeTransaction {
    pub amount: Amount,
    pub peer: NativePeer,
    /// Independent protocol bits; pending and failed are not silently collapsed.
    pub flags: NativeFlags,
    pub title: Option<String>,
    pub description: Option<String>,
    pub photo: Option<RawResponse>,
    pub withdrawal: Option<WithdrawalReceipt>,
    pub bot_payload: Option<Bytes>,
    pub message: Option<MessageId>,
    pub media: Option<Vec<RawResponse>>,
    pub subscription_period: Option<u32>,
    pub giveaway_post: Option<MessageId>,
    pub gift: Option<RawResponse>,
    /// Older observations lack this projection and require explicit re-reading
    /// before they can support gift-expense reconciliation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gift_identity: Option<GiftIdentity>,
    pub floodskip_number: Option<u32>,
    pub commission_per_mille: Option<u32>,
    pub affiliate: Option<NativeAffiliate>,
    pub paid_messages: Option<u32>,
    pub premium_gift_months: Option<u32>,
    pub ads_proceeds: Option<(i64, i64)>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UserTransaction {
    InvoicePayment,
    PaidMediaPayment,
    GiftPurchase,
    PremiumPurchase,
    BusinessAccountTransfer,
    Unknown(String),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Affiliate {
    pub peer: Option<Peer>,
    pub commission_per_mille: u32,
    pub amount: Amount,
}
#[derive(Clone, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserPartner {
    pub user: UserId,
    pub transaction: UserTransaction,
    pub affiliate: Option<Affiliate>,
    pub invoice_payload: Option<Bytes>,
    pub subscription_period: Option<u32>,
    #[serde(
        default,
        deserialize_with = "crate::codec::json_value::deserialize_option"
    )]
    pub paid_media: Option<Vec<serde_json::Value>>,
    pub paid_media_payload: Option<Bytes>,
    #[serde(
        default,
        deserialize_with = "crate::codec::json_value::deserialize_option"
    )]
    pub gift: Option<serde_json::Value>,
    pub premium_subscription_duration: Option<u32>,
}
impl PartialEq for UserPartner {
    fn eq(&self, other: &Self) -> bool {
        let Self {
            user,
            transaction,
            affiliate,
            invoice_payload,
            subscription_period,
            paid_media,
            paid_media_payload,
            gift,
            premium_subscription_duration,
        } = self;
        *user == other.user
            && *transaction == other.transaction
            && *affiliate == other.affiliate
            && *invoice_payload == other.invoice_payload
            && *subscription_period == other.subscription_period
            && *paid_media_payload == other.paid_media_payload
            && *premium_subscription_duration == other.premium_subscription_duration
            && equal_object(gift, &other.gift)
            && match (paid_media, &other.paid_media) {
                (Some(a), Some(b)) => {
                    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| json_values_equal(a, b))
                }
                (None, None) => true,
                _ => false,
            }
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Withdrawal {
    Pending,
    Failed,
    Succeeded(WithdrawalReceipt),
    Unknown(String),
}
#[derive(Clone, Eq, Serialize, Deserialize)]
pub enum Partner {
    User(Box<UserPartner>),
    Chat {
        chat: Peer,
        #[serde(
            default,
            deserialize_with = "crate::codec::json_value::deserialize_option"
        )]
        gift: Option<serde_json::Value>,
    },
    AffiliateProgram {
        sponsor: Option<Peer>,
        commission_per_mille: u32,
    },
    Fragment {
        withdrawal: Option<Withdrawal>,
    },
    TelegramAds,
    TelegramApi {
        request_count: u32,
    },
    Other,
    Unknown(String),
}
impl PartialEq for Partner {
    fn eq(&self, other: &Self) -> bool {
        match self {
            Self::User(a) => matches!(other, Self::User(b) if a == b),
            Self::Chat { chat, gift } => {
                matches!(other, Self::Chat { chat: b, gift: g } if chat == b && equal_object(gift, g))
            }
            Self::AffiliateProgram {
                sponsor,
                commission_per_mille,
            } => matches!(
                other, Self::AffiliateProgram { sponsor: b, commission_per_mille: c }
                    if sponsor == b && commission_per_mille == c
            ),
            Self::Fragment { withdrawal } => {
                matches!(other, Self::Fragment { withdrawal: b } if withdrawal == b)
            }
            Self::TelegramAds => matches!(other, Self::TelegramAds),
            Self::TelegramApi { request_count } => {
                matches!(other, Self::TelegramApi { request_count: b } if request_count == b)
            }
            Self::Other => matches!(other, Self::Other),
            Self::Unknown(a) => matches!(other, Self::Unknown(b) if a == b),
        }
    }
}

fn equal_object(a: &Option<Value>, b: &Option<Value>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => json_values_equal(a, b),
        (None, None) => true,
        _ => false,
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpTransaction {
    /// HTTP transaction amounts are nonnegative magnitudes. The source/receiver
    /// field determines direction; absent direction is not invented.
    pub amount: Amount,
    pub source: Option<Partner>,
    pub receiver: Option<Partner>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Details {
    Native(Box<NativeTransaction>),
    BotApi(Box<HttpTransaction>),
}
#[derive(Clone, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Transaction {
    /// Refunds can reuse an original transaction ID. This field alone is not a
    /// unique history-record key and is never parsed as an integer.
    pub id: String,
    pub date: i64,
    pub details: Details,
    /// Complete transaction constructor/object. Older saved snapshots may lack
    /// this field and must be explicitly re-normalized before ledger admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw: Option<RawResponse>,
}
impl PartialEq for Transaction {
    fn eq(&self, other: &Self) -> bool {
        self.same_projection(other) && self.raw == other.raw
    }
}
impl Transaction {
    /// Compare decoded fields when the caller has already matched wire evidence.
    pub(crate) fn same_projection(&self, other: &Self) -> bool {
        let Self {
            id,
            date,
            details,
            raw: _,
        } = self;
        *id == other.id && *date == other.date && *details == other.details
    }

    /// Exact signed delta when the protocol provides direction. A missing HTTP
    /// source and receiver returns None, even if its amount is nonzero.
    pub fn delta_nanostars(&self) -> Option<i128> {
        match &self.details {
            Details::Native(v) => Some(v.amount.total_nanos()),
            Details::BotApi(v) => match (&v.source, &v.receiver) {
                (Some(_), None) => Some(v.amount.total_nanos()),
                (None, Some(_)) => Some(-v.amount.total_nanos()),
                _ => None,
            },
        }
    }
    pub fn direction(&self) -> Option<Direction> {
        match &self.details {
            Details::Native(v) => match v.amount.total_nanos().cmp(&0) {
                std::cmp::Ordering::Greater => Some(Direction::Incoming),
                std::cmp::Ordering::Less => Some(Direction::Outgoing),
                std::cmp::Ordering::Equal => None,
            },
            Details::BotApi(v) => match (&v.source, &v.receiver) {
                (Some(_), None) => Some(Direction::Incoming),
                (None, Some(_)) => Some(Direction::Outgoing),
                _ => None,
            },
        }
    }
    pub fn validate(&self, protocol: Protocol) -> Result<(), TransportError> {
        if !text(&self.id, false) || self.date < 0 {
            return Err(invalid());
        }
        if let Some(raw) = &self.raw
            && (raw.bytes.is_empty()
                || raw.bytes.len() > MAX_RESPONSE_BYTES
                || !matches!((protocol, &raw.format),
                    (Protocol::Native, crate::event::RawFormat::Mtproto { layer }) if *layer > 0)
                    && !matches!(
                        (protocol, &raw.format),
                        (Protocol::BotApi, crate::event::RawFormat::BotApi)
                    ))
        {
            return Err(invalid());
        }
        match (&self.details, protocol) {
            (Details::Native(v), Protocol::Native) => v.validate(),
            (Details::BotApi(v), Protocol::BotApi) => v.validate(),
            _ => Err(invalid()),
        }
    }
}

fn peer(value: Peer) -> Result<(), TransportError> {
    if value.bare_id() <= 0 {
        return Err(invalid());
    }
    Ok(())
}
fn payload(value: &Option<Bytes>) -> Result<(), TransportError> {
    if value.as_ref().is_some_and(|v| v.len() > 65536) {
        return Err(invalid());
    }
    Ok(())
}
fn opaque(value: &RawResponse) -> Result<(), TransportError> {
    if !matches!(value.format, crate::event::RawFormat::Mtproto { layer } if layer > 0)
        || value.bytes.is_empty()
        || value.bytes.len() > MAX_RESPONSE_BYTES
    {
        return Err(invalid());
    }
    Ok(())
}
impl WithdrawalReceipt {
    fn validate(&self) -> Result<(), TransportError> {
        if self.date < 0 || !text(&self.url, false) {
            return Err(invalid());
        }
        Ok(())
    }
}
impl NativeTransaction {
    fn validate(&self) -> Result<(), TransportError> {
        if self.gift_identity.is_some() && self.gift.is_none() {
            return Err(invalid());
        }
        self.amount.validate()?;
        if let NativePeer::Peer(p) = self.peer {
            peer(p)?;
        }
        for value in [&self.title, &self.description].into_iter().flatten() {
            if !text(value, true) {
                return Err(invalid());
            }
        }
        for value in [&self.photo, &self.gift].into_iter().flatten() {
            opaque(value)?;
        }
        if let Some(media) = &self.media {
            if media.len() > 100 {
                return Err(invalid());
            }
            for value in media {
                opaque(value)?;
            }
        }
        if let Some(v) = &self.withdrawal {
            v.validate()?;
        }
        payload(&self.bot_payload)?;
        if [self.message, self.giveaway_post]
            .into_iter()
            .flatten()
            .any(|v| v.0 <= 0)
            || self.ads_proceeds.is_some_and(|(a, b)| a < 0 || b < a)
        {
            return Err(invalid());
        }
        if let Some(affiliate) = &self.affiliate {
            peer(affiliate.peer)?;
            affiliate.amount.validate()?;
        }
        Ok(())
    }
}
fn object(value: &serde_json::Value) -> Result<(), TransportError> {
    if !value.is_object() {
        return Err(invalid());
    }
    crate::codec::check_size(value, MAX_RESPONSE_BYTES).map_err(|_| invalid())
}
impl Partner {
    fn validate(&self) -> Result<(), TransportError> {
        match self {
            Self::User(v) => {
                if v.user.0 <= 0 {
                    return Err(invalid());
                }
                if let UserTransaction::Unknown(kind) = &v.transaction
                    && !text(kind, false)
                {
                    return Err(invalid());
                }
                if let Some(affiliate) = &v.affiliate {
                    if let Some(p) = affiliate.peer {
                        peer(p)?;
                    }
                    affiliate.amount.validate()?;
                }
                payload(&v.invoice_payload)?;
                payload(&v.paid_media_payload)?;
                if let Some(gift) = &v.gift {
                    object(gift)?;
                }
                if let Some(media) = &v.paid_media {
                    if media.len() > 100 {
                        return Err(invalid());
                    }
                    for media in media {
                        object(media)?;
                    }
                }
            }
            Self::Chat { chat, gift } => {
                peer(*chat)?;
                if let Some(gift) = gift {
                    object(gift)?;
                }
            }
            Self::AffiliateProgram {
                sponsor: Some(p), ..
            } => peer(*p)?,
            Self::Fragment {
                withdrawal: Some(Withdrawal::Succeeded(v)),
            } => v.validate()?,
            Self::Fragment {
                withdrawal: Some(Withdrawal::Unknown(kind)),
            }
            | Self::Unknown(kind)
                if !text(kind, false) =>
            {
                return Err(invalid());
            }
            _ => {}
        }
        Ok(())
    }
}
impl HttpTransaction {
    fn validate(&self) -> Result<(), TransportError> {
        self.amount.validate()?;
        if self.amount.total_nanos() < 0 || self.source.is_some() && self.receiver.is_some() {
            return Err(invalid());
        }
        for value in [&self.source, &self.receiver].into_iter().flatten() {
            value.validate()?;
        }
        Ok(())
    }
}

redacted!(
    Amount,
    NativePeer,
    WithdrawalReceipt,
    NativeAffiliate,
    GiftIdentity,
    NativeTransaction,
    UserTransaction,
    Affiliate,
    UserPartner,
    Withdrawal,
    Partner,
    HttpTransaction,
    Details,
    Transaction
);
