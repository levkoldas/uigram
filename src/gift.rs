//! Telegram gifts, including catalog reads and account inventory.

use crate::{
    business::Account,
    event::RawFormat,
    model::{BotId, Peer},
    rate::RateController,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

mod observation;
pub use observation::*;
pub mod control;
pub mod reconcile;
pub mod service;

pub const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_CATALOG: usize = 4096;
pub const MAX_PAGE: usize = 100;
pub const MAX_TEXT_BYTES: usize = 64 * 1024;
pub const MAX_ATTRIBUTES: usize = 64;
/// Local resource bound for a canonical unique-gift name, not a Telegram limit.
pub const MAX_NAME_BYTES: usize = 4096;
pub(crate) const MAX_OFFSET_BYTES: usize = 4096;

pub(crate) fn invalid() -> TransportError {
    TransportError::Invalid("invalid gift query or observation".into())
}
pub(crate) fn text(value: &str, empty: bool) -> bool {
    (empty || !value.is_empty()) && value.len() <= MAX_TEXT_BYTES
}
pub(crate) fn peer(value: Peer) -> bool {
    matches!(value, Peer::User(1..) | Peer::Channel(1..))
}
pub(crate) fn raw_valid(value: &RawResponse, protocol: Protocol) -> bool {
    !value.bytes.is_empty()
        && value.bytes.len() <= MAX_RESPONSE_BYTES
        && matches!(
            (protocol, &value.format),
            (Protocol::Native, RawFormat::Mtproto { layer: 1.. })
                | (Protocol::BotApi, RawFormat::BotApi)
        )
}
pub(crate) fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(_) => TransportError::Retryable("gift read interrupted".into()),
        TransportError::NotModified | TransportError::NotFound => invalid(),
        other => other,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Owner {
    /// A public user or channel inventory; access remains subject to Telegram.
    Peer(Peer),
    Business(Account),
}
impl Owner {
    pub fn peer(&self) -> Peer {
        match self {
            Self::Peer(peer) => *peer,
            Self::Business(account) => Peer::User(account.owner.0),
        }
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeFilters {
    pub exclude_unsaved: bool,
    pub exclude_saved: bool,
    pub exclude_unlimited: bool,
    pub exclude_unique: bool,
    pub exclude_upgradable: bool,
    pub exclude_unupgradable: bool,
    pub sort_by_value: bool,
    pub peer_color_available: bool,
    /// Hosted gifts and blockchain gifts are different categories.
    pub exclude_hosted: bool,
    pub collection_id: Option<i32>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpFilters {
    /// Unsupported for public user inventories. For channels, Telegram forces
    /// true unless the bot has can_post_messages. None leaves server defaults.
    pub exclude_unsaved: Option<bool>,
    /// Unsupported for public user inventories. For channels, Telegram forces
    /// false unless the bot has can_post_messages.
    pub exclude_saved: Option<bool>,
    pub exclude_unlimited: bool,
    pub exclude_limited_upgradable: bool,
    pub exclude_limited_non_upgradable: bool,
    pub exclude_unique: bool,
    pub exclude_from_blockchain: bool,
    pub sort_by_price: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Filters {
    Native(NativeFilters),
    Http(HttpFilters),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Request {
    /// None means unconditional. Conditional hashes are native-only and nonzero.
    Catalog { hash: Option<i32> },
    /// Canonical unique gift name / native slug, without a link prefix.
    Unique { name: String },
    /// Native account-level send eligibility for a regular catalog gift. This
    /// has no recipient, business owner, purchase price or mutation authority.
    CanSend { gift: Id },
    Inventory {
        owner: Owner,
        filters: Filters,
        offset: String,
        limit: u16,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub bot: BotId,
    pub protocol: Protocol,
    pub request: Request,
}
impl Query {
    pub fn can_send(bot: BotId, protocol: Protocol, gift: Id) -> Self {
        Self {
            bot,
            protocol,
            request: Request::CanSend { gift },
        }
    }
    pub fn unique(bot: BotId, protocol: Protocol, name: impl Into<String>) -> Self {
        Self {
            bot,
            protocol,
            request: Request::Unique { name: name.into() },
        }
    }
    pub fn catalog(bot: BotId, protocol: Protocol) -> Self {
        Self {
            bot,
            protocol,
            request: Request::Catalog { hash: None },
        }
    }
    pub fn inventory(bot: BotId, protocol: Protocol, owner: Owner) -> Self {
        Self {
            bot,
            protocol,
            request: Request::Inventory {
                owner,
                filters: match protocol {
                    Protocol::Native => Filters::Native(NativeFilters::default()),
                    Protocol::BotApi => Filters::Http(HttpFilters::default()),
                },
                offset: String::new(),
                limit: MAX_PAGE as u16,
            },
        }
    }
    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot != bot || bot.0 <= 0 || self.protocol != protocol {
            return Err(invalid());
        }
        match &self.request {
            Request::CanSend { gift } => {
                gift.validate(protocol)?;
                if protocol != Protocol::Native {
                    return Err(TransportError::Unsupported(
                        "HTTP has no gift send-eligibility query".into(),
                    ));
                }
            }
            Request::Unique { name } => {
                if name.is_empty()
                    || name.len() > MAX_NAME_BYTES
                    || name.chars().any(char::is_control)
                {
                    return Err(invalid());
                }
            }
            Request::Catalog { hash } => {
                if *hash == Some(0) {
                    return Err(invalid());
                }
                if hash.is_some() && protocol != Protocol::Native {
                    return Err(TransportError::Unsupported(
                        "HTTP gift catalogs have no conditional hash".into(),
                    ));
                }
            }
            Request::Inventory {
                owner,
                filters,
                offset,
                limit,
            } => {
                if !peer(owner.peer())
                    || offset.len() > MAX_OFFSET_BYTES
                    || !(1..=MAX_PAGE).contains(&usize::from(*limit))
                {
                    return Err(invalid());
                }
                if let Owner::Business(account) = owner {
                    account.validate(protocol)?;
                }
                match (protocol, filters) {
                    (Protocol::Native, Filters::Native(_)) => {}
                    (Protocol::BotApi, Filters::Http(f)) => {
                        if matches!(owner, Owner::Peer(Peer::User(_)))
                            && (f.exclude_saved.is_some() || f.exclude_unsaved.is_some())
                        {
                            return Err(TransportError::Unsupported(
                                "public HTTP user gifts have no saved/unsaved controls".into(),
                            ));
                        }
                    }
                    _ => {
                        return Err(TransportError::Unsupported(
                            "gift filters belong to another protocol".into(),
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}
/// Telegram's current observation, not a reservation or permission to spend.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SendEligibility {
    Allowed,
    Denied { reason: GiftText },
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub enum Data {
    CanSend(SendEligibility),
    Unique(Box<Unique>),
    Catalog {
        hash: Option<i32>,
        gifts: Vec<Gift>,
    },
    /// Reuse the catalog associated with the query hash; this is not an empty list.
    NotModified,
    Inventory {
        total_count: u32,
        gifts: Vec<OwnedGift>,
        next_offset: Option<String>,
        /// Native-only optional observation.
        chat_notifications_enabled: Option<bool>,
    },
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub query: Query,
    pub data: Data,
    /// Complete bounded response, including ancillary peers and future HTTP fields.
    pub raw: RawResponse,
}
impl Snapshot {
    pub fn validate(&self) -> Result<(), TransportError> {
        let q = &self.query;
        q.validate(q.bot, q.protocol)?;
        if !raw_valid(&self.raw, q.protocol) {
            return Err(invalid());
        }
        match (&q.request, &self.data) {
            (Request::CanSend { .. }, Data::CanSend(result)) => {
                if let SendEligibility::Denied { reason } = result {
                    reason.validate(q.protocol)?;
                    if reason
                        .entities
                        .as_ref()
                        .is_none_or(|v| v.format != self.raw.format)
                    {
                        return Err(invalid());
                    }
                }
            }
            (Request::Unique { name }, Data::Unique(gift)) => {
                gift.validate(q.bot, q.protocol)?;
                if gift.name != *name {
                    return Err(invalid());
                }
            }
            (Request::Catalog { .. }, Data::Catalog { hash, gifts }) => {
                if hash.is_some() != (q.protocol == Protocol::Native) || gifts.len() > MAX_CATALOG {
                    return Err(invalid());
                }
                for gift in gifts {
                    if q.protocol == Protocol::BotApi && !matches!(gift, Gift::Regular(_)) {
                        return Err(invalid());
                    }
                    gift.validate(q.bot, q.protocol)?;
                }
            }
            (Request::Catalog { hash: Some(_) }, Data::NotModified)
                if q.protocol == Protocol::Native => {}
            (
                Request::Inventory { offset, limit, .. },
                Data::Inventory {
                    gifts,
                    next_offset,
                    chat_notifications_enabled,
                    ..
                },
            ) => {
                if gifts.len() > usize::from(*limit)
                    || next_offset
                        .as_ref()
                        .is_some_and(|v| v.is_empty() || v.len() > MAX_OFFSET_BYTES || v == offset)
                    || (q.protocol == Protocol::BotApi && chat_notifications_enabled.is_some())
                {
                    return Err(invalid());
                }
                for gift in gifts {
                    gift.validate(q.bot, q.protocol)?;
                }
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
    /// Continues only the same inventory. Empty pages may still have a cursor;
    /// counts and pages do not form a stable snapshot while gifts change hands.
    pub fn next_query(&self) -> Result<Option<Query>, TransportError> {
        self.validate()?;
        let (
            Request::Inventory {
                owner,
                filters,
                limit,
                ..
            },
            Data::Inventory {
                next_offset: Some(next),
                ..
            },
        ) = (&self.query.request, &self.data)
        else {
            return Ok(None);
        };
        Ok(Some(Query {
            bot: self.query.bot,
            protocol: self.query.protocol,
            request: Request::Inventory {
                owner: owner.clone(),
                filters: filters.clone(),
                offset: next.clone(),
                limit: *limit,
            },
        }))
    }
}

#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    async fn query_gifts(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError>;
}

/// Deadline-bound reads with shared flood cooldown, cancellation and no retries.
pub struct Reader {
    transport: Arc<dyn Transport>,
    rate: Arc<RateController>,
    timeout: Duration,
}
impl Reader {
    pub fn new(
        transport: Arc<dyn Transport>,
        rate: Arc<RateController>,
        timeout: Duration,
    ) -> Result<Self, TransportError> {
        if transport.bot().0 <= 0
            || timeout.is_zero()
            || tokio::time::Instant::now().checked_add(timeout).is_none()
        {
            return Err(invalid());
        }
        Ok(Self {
            transport,
            rate,
            timeout,
        })
    }
    pub async fn read(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError> {
        query.validate(self.transport.bot(), self.transport.protocol())?;
        let snapshot = self
            .rate
            .read_with_cooldown(
                query.bot,
                self.timeout,
                cancel,
                "gift read",
                async |child| {
                    self.transport
                        .query_gifts(query, child)
                        .await
                        .map_err(read_error)
                },
            )
            .await?;
        snapshot.validate()?;
        if snapshot.query != *query {
            return Err(invalid());
        }
        Ok(snapshot)
    }
}
crate::stars::redacted!(Query, Request, Data, Snapshot, SendEligibility);
