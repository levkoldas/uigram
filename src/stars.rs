//! Read Telegram Stars balances and transaction history.

use crate::{
    event::RawFormat,
    model::BotId,
    rate::RateController,
    receipt::Protocol,
    transport::{RawResponse, TransportError},
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

mod transaction;
pub use transaction::*;
pub mod transfer;

pub const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_PAGE: usize = 100;
pub(crate) const MAX_TEXT: usize = 4096;

pub(crate) fn invalid() -> TransportError {
    TransportError::Invalid("invalid Stars query or response metadata".into())
}
pub(crate) fn text(value: &str, empty: bool) -> bool {
    (empty || !value.is_empty()) && value.len() <= MAX_TEXT
}
pub(crate) fn read_error(error: TransportError) -> TransportError {
    match error {
        TransportError::Uncertain(_) => {
            TransportError::Retryable("Stars read failed without a usable response".into())
        }
        other => other,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Incoming,
    Outgoing,
}

/// Native offsets are opaque. HTTP offsets count transactions and cannot be
/// substituted for native offsets, even when the native string looks numeric.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Offset {
    Native(String),
    BotApi(u32),
}

// The official HTTP server parses offsets independently of the page limit,
// using a signed 32-bit integer.
pub(crate) const MAX_HTTP_OFFSET: u32 = i32::MAX as u32;
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    Balance,
    /// Balance of a connected business account, separate from the bot's balance.
    BusinessBalance {
        connection: crate::business::Id,
    },
    History {
        offset: Offset,
        limit: u16,
        /// Native filter. None selects both incoming and outgoing transactions.
        direction: Option<Direction>,
        /// Native filter; the identifier is opaque, not a payment charge alias.
        subscription_id: Option<String>,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub bot: BotId,
    pub request: Request,
}
impl Query {
    pub fn business_balance(bot: BotId, connection: crate::business::Id) -> Self {
        Self {
            bot,
            request: Request::BusinessBalance { connection },
        }
    }
    pub fn balance(bot: BotId) -> Self {
        Self {
            bot,
            request: Request::Balance,
        }
    }
    pub fn history(bot: BotId, protocol: Protocol) -> Self {
        Self {
            bot,
            request: Request::History {
                offset: match protocol {
                    Protocol::Native => Offset::Native(String::new()),
                    Protocol::BotApi => Offset::BotApi(0),
                },
                limit: MAX_PAGE as u16,
                direction: None,
                subscription_id: None,
            },
        }
    }

    pub(crate) fn history_offset(&self) -> Option<&Offset> {
        match &self.request {
            Request::History { offset, .. } => Some(offset),
            _ => None,
        }
    }

    pub(crate) fn history_at(&self, offset: &Offset) -> Option<Self> {
        let Request::History {
            limit,
            direction,
            subscription_id,
            ..
        } = &self.request
        else {
            return None;
        };
        Some(Self {
            bot: self.bot,
            request: Request::History {
                offset: offset.clone(),
                limit: *limit,
                direction: *direction,
                subscription_id: subscription_id.clone(),
            },
        })
    }

    pub fn validate(&self, bot: BotId, protocol: Protocol) -> Result<(), TransportError> {
        if self.bot != bot || bot.0 <= 0 {
            return Err(invalid());
        }
        if let Request::BusinessBalance { connection } = &self.request {
            connection.validate().map_err(|_| invalid())?;
            if !matches!(
                (protocol, connection),
                (Protocol::Native, crate::business::Id::Mtproto(_))
                    | (Protocol::BotApi, crate::business::Id::BotApi(_))
            ) {
                return Err(invalid());
            }
        }
        if let Request::History {
            offset,
            limit,
            direction,
            subscription_id,
        } = &self.request
        {
            if !(1..=MAX_PAGE).contains(&usize::from(*limit))
                || subscription_id.as_ref().is_some_and(|v| !text(v, false))
            {
                return Err(invalid());
            }
            match (protocol, offset) {
                (Protocol::Native, Offset::Native(v)) if text(v, true) => {}
                (Protocol::BotApi, Offset::BotApi(v)) if *v <= MAX_HTTP_OFFSET => {
                    if direction.is_some() || subscription_id.is_some() {
                        return Err(TransportError::Unsupported(
                            "HTTP Stars history has no direction or subscription filter".into(),
                        ));
                    }
                }
                _ => return Err(invalid()),
            }
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Data {
    Balance(Amount),
    History {
        /// Included by the native method, absent in the HTTP history response.
        balance: Option<Amount>,
        /// None preserves a native response that omitted its optional history.
        transactions: Option<Vec<Transaction>>,
        /// Native server cursor or computed HTTP offset after a nonempty page.
        /// None is not proof of a complete or immutable account history.
        next: Option<Offset>,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub query: Query,
    pub data: Data,
    pub raw: RawResponse,
}
impl Snapshot {
    pub fn validate(&self) -> Result<(), TransportError> {
        let protocol = match self.raw.format {
            RawFormat::Mtproto { layer } if layer > 0 => Protocol::Native,
            RawFormat::BotApi => Protocol::BotApi,
            _ => return Err(invalid()),
        };
        self.query.validate(self.query.bot, protocol)?;
        if self.raw.bytes.is_empty() || self.raw.bytes.len() > MAX_RESPONSE_BYTES {
            return Err(invalid());
        }
        match (&self.query.request, &self.data) {
            (Request::Balance | Request::BusinessBalance { .. }, Data::Balance(amount)) => {
                amount.validate()?
            }
            (
                Request::History {
                    offset,
                    limit,
                    direction,
                    ..
                },
                Data::History {
                    balance,
                    transactions,
                    next,
                },
            ) => {
                if balance.is_some() != (protocol == Protocol::Native)
                    || protocol == Protocol::BotApi && transactions.is_none()
                {
                    return Err(invalid());
                }
                if let Some(balance) = balance {
                    balance.validate()?;
                }
                if let Some(transactions) = transactions {
                    if transactions.len() > usize::from(*limit) {
                        return Err(invalid());
                    }
                    for transaction in transactions {
                        transaction.validate(protocol)?;
                        if transaction
                            .raw
                            .as_ref()
                            .is_some_and(|raw| raw.format != self.raw.format)
                        {
                            return Err(invalid());
                        }
                        if let Some(wanted) = direction
                            && transaction
                                .direction()
                                .is_some_and(|actual| actual != *wanted)
                        {
                            return Err(invalid());
                        }
                    }
                }
                match (protocol, offset, next) {
                    (Protocol::Native, Offset::Native(old), Some(Offset::Native(new)))
                        if text(new, false) && new != old => {}
                    (Protocol::Native, _, None) => {}
                    (Protocol::BotApi, Offset::BotApi(old), Some(Offset::BotApi(new)))
                        if transactions.as_ref().is_some_and(|v| {
                            !v.is_empty() && u64::from(*old) + v.len() as u64 == u64::from(*new)
                        }) => {}
                    (Protocol::BotApi, _, None)
                        if transactions.as_ref().is_some_and(Vec::is_empty) => {}
                    _ => return Err(invalid()),
                }
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
    /// Continues the same query and filters. HTTP pages with fewer than `limit`
    /// rows still advance. An empty page ends pagination; advancing past the
    /// HTTP offset range returns an error rather than claiming the history ended.
    pub fn next_query(&self) -> Result<Option<Query>, TransportError> {
        self.validate()?;
        self.validate_continuation()?;
        Ok(self
            .history_successor()
            .and_then(|offset| self.query.history_at(offset)))
    }

    // A last representable HTTP offset can return a nonempty page. It is
    // valid read evidence, but a durable crawler cannot commit its successor.
    pub(crate) fn validate_continuation(&self) -> Result<(), TransportError> {
        if matches!(self.history_successor(), Some(Offset::BotApi(offset)) if *offset > MAX_HTTP_OFFSET)
        {
            return Err(TransportError::Unsupported(
                "Stars history continuation exceeds the Bot API offset range".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn history_successor(&self) -> Option<&Offset> {
        match &self.data {
            Data::History { next, .. } => next.as_ref(),
            _ => None,
        }
    }
}

#[async_trait]
pub trait Transport: Send + Sync {
    fn bot(&self) -> BotId;
    fn protocol(&self) -> Protocol;
    async fn query_stars(
        &self,
        query: &Query,
        cancel: &CancellationToken,
    ) -> Result<Snapshot, TransportError>;
}

/// Bounded reads with a shared cooldown and no hidden retry loop or history cache.
pub struct Reader {
    transport: Arc<dyn Transport>,
    rate: Arc<RateController>,
    timeout: Duration,
}
impl Reader {
    pub fn bot(&self) -> BotId {
        self.transport.bot()
    }
    pub fn protocol(&self) -> Protocol {
        self.transport.protocol()
    }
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
                "Stars read",
                async |child| {
                    self.transport
                        .query_stars(query, child)
                        .await
                        .map_err(read_error)
                },
            )
            .await?;
        snapshot.validate()?;
        if snapshot.query != *query
            || !matches!(
                (self.transport.protocol(), &snapshot.raw.format),
                (Protocol::Native, RawFormat::Mtproto { .. })
                    | (Protocol::BotApi, RawFormat::BotApi)
            )
        {
            return Err(invalid());
        }
        Ok(snapshot)
    }
}

macro_rules! redacted {
    ($($ty:ty),+ $(,)?) => {$(
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($ty), "([redacted])"))
            }
        }
    )+};
}
pub(crate) use redacted;
redacted!(Offset, Request, Query, Data, Snapshot);
